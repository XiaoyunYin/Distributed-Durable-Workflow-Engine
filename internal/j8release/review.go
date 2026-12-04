package j8release

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

type ScanReview struct {
	Schema, Policy         string
	Seal                   SealRef
	Images                 map[string]ReviewedImage
	DB                     DBIdentity
	DBMetadataSHA256       string
	Reviewer, ReviewRecord string
	ReviewedAt             time.Time
	ValidFrom              time.Time `json:"valid_from"`
	ExpiresAt              time.Time `json:"expires_at"`
	Decisions              []ScanDecision
	Classifications        []Classification
}

type ReviewedImage struct {
	Digest, ArchiveSHA256, SPDXSHA256, SyftSHA256, ReportSHA256 string
}

type ScanDecision struct {
	ID, Kind, Scope, Key                 string
	Rationale, Evidence, Owner, Tracking string
	Exposure, Control                    string
	ExpiresAt, ReviewBy                  *time.Time
	Members                              []RawMatch
	Count                                int
	Multiplicity                         map[string]int
	MembershipSHA256                     string
}

type Classification struct {
	Match                         RawMatch
	Attribution                   *RawMatch
	Severity, Rationale, Evidence string
	FixDisputed                   bool
	VendorAdvisory                string
}

type MatchDecision struct {
	Occurrence
	DecisionID     string          `json:"decision_id"`
	Classification *Classification `json:"classification,omitempty"`
}

type FixRequest struct {
	Match                               RawMatch
	Ecosystem, Advisory, VendorAdvisory string
	Name, Source, Installed             string
	ReportedFixed                       []string
}

type FixCheck struct {
	Request    FixRequest
	CheckedAt  time.Time
	Sources    []string
	Applicable bool
	Detail     string
}

type Totals struct {
	Severity map[string]int `json:"severity"`
	FixState map[string]int `json:"fix_state"`
}

type AcceptedExposure struct {
	HighAcceptance
	Exposure, Control, Owner, Tracking string
}

type ScanDispositions struct {
	Policy, Reviewer, ReviewRecord   string
	ReviewSHA256, DBMetadataSHA256   string
	Seal                             SealRef
	DB                               DBIdentity
	Images                           map[string]ReviewedImage
	ReviewedAt, ValidFrom, ExpiresAt time.Time
	Decisions                        []ScanDecision     `json:"decisions"`
	RawMatches                       []MatchDecision    `json:"raw_matches"`
	Totals                           map[string]Totals  `json:"totals"`
	AcceptedExposures                []AcceptedExposure `json:"accepted_exposures"`
	Owner                            string
	OwnerApprovedAt                  time.Time
	FixChecks                        []FixCheck `json:"fix_checks"`
}

type EvaluationReceipt struct {
	Release     Binding
	GrantSHA256 string
	Scan        ScanDispositions
}

func (r EvaluationReceipt) Predicate(hash string) SealedBuildPredicate {
	return SealedBuildPredicate{Build: r.Scan.Seal, Release: r.Release, EvaluationSHA256: hash}
}

func (r EvaluationReceipt) Check(g Grant, binding Binding, grantHash string, now time.Time) error {
	if r.Release != binding || r.GrantSHA256 != grantHash || !sha.MatchString(grantHash) ||
		r.Scan.Seal != g.Seal || r.Scan.ReviewSHA256 != g.ScanReviewSHA256 || r.Scan.Policy != ScanPolicy ||
		r.Scan.Owner != g.Owner || !r.Scan.OwnerApprovedAt.Equal(g.ApprovedAt) {
		return errors.New("evaluation receipt does not match this release grant")
	}
	if g.ApprovedAt.Before(r.Scan.ReviewedAt) || g.ApprovedAt.After(now) ||
		now.Before(r.Scan.ValidFrom) || !now.Before(r.Scan.ExpiresAt) {
		return errors.New("scan review or grant is outside the approval window")
	}
	if err := r.Scan.DB.Validate(now); err != nil {
		return err
	}
	if err := checkDecisionTimes(r.Scan.Decisions, r.Scan.ExpiresAt, now); err != nil {
		return err
	}
	return checkAcceptances(g, r.Scan.Decisions)
}

func checkDecisionTimes(decisions []ScanDecision, approvalEnd, now time.Time) error {
	for _, d := range decisions {
		if d.ExpiresAt != nil && (!now.Before(*d.ExpiresAt) || d.ExpiresAt.After(approvalEnd)) {
			return fmt.Errorf("decision %s expired or outside the review window", d.ID)
		}
		if d.ReviewBy != nil && !now.Before(*d.ReviewBy) {
			return fmt.Errorf("decision %s is past its review date", d.ID)
		}
	}
	return nil
}

func checkAcceptances(g Grant, decisions []ScanDecision) error {
	exceptions := map[string]time.Time{}
	for _, d := range decisions {
		if d.Kind == "exception" {
			if d.ExpiresAt == nil {
				return fmt.Errorf("High exception %s missing expiry", d.ID)
			}
			exceptions[d.ID] = *d.ExpiresAt
		}
	}
	if len(exceptions) != len(g.HighAcceptances) {
		return errors.New("grant must accept exactly the reviewed High groups")
	}
	for _, a := range g.HighAcceptances {
		if !a.ExpiresAt.Equal(exceptions[a.GroupID]) || !a.ExpiresAt.After(g.ApprovedAt) ||
			a.ExpiresAt.Sub(g.ApprovedAt) > 14*24*time.Hour {
			return errors.New("mismatched owner acceptance of High exception")
		}
		delete(exceptions, a.GroupID)
	}
	return nil
}

type matchIndex struct {
	role string
	row  int
}

func indexOf(member RawMatch) matchIndex {
	if member.Index == nil {
		return matchIndex{member.Role, -1}
	}
	return matchIndex{member.Role, *member.Index}
}

func (i matchIndex) before(other matchIndex) bool {
	return i.role < other.role || i.role == other.role && i.row < other.row
}

func MatchMembership(members []RawMatch) (map[string]int, string) {
	multiplicity := map[string]int{}
	for _, m := range members {
		multiplicity[m.Role+":"+m.Hash]++
	}
	canonical, _ := json.Marshal(members) // The member fields are all JSON primitives.
	return multiplicity, checksum(canonical)
}

func complete(values ...string) bool {
	return !slices.ContainsFunc(values, func(s string) bool { return strings.TrimSpace(s) == "" })
}

func severity(value string) string {
	value = strings.ToLower(value)
	if slices.Contains([]string{"critical", "high", "medium", "low", "negligible"}, value) {
		return value
	}
	return ""
}

func utc(t time.Time) bool {
	_, offset := t.Zone()
	return !t.IsZero() && offset == 0
}

func decisionFor(d ScanDecision, o, attributed Occurrence, c *Classification) (*FixRequest, error) {
	scannerSeverity := severity(o.Severity)
	reviewedSeverity := scannerSeverity
	if o.Disputed {
		reviewedSeverity = ""
	}
	if c != nil {
		if c.Severity != "" {
			if scannerSeverity != "" && !o.Disputed {
				return nil, errors.New("individual severity classification requires an Unknown or disputed finding")
			}
			reviewedSeverity = severity(c.Severity)
		}
		if !complete(c.Rationale, c.Evidence) {
			return nil, errors.New("individual classification lacks evidence")
		}
	}
	if reviewedSeverity == "" {
		return nil, errors.New("unresolved Unknown or disputed finding")
	}
	if d.Kind == "false-positive" || d.Kind == "unaffected" {
		if len(d.Members) != 1 || d.Scope != "" || d.Key != "" || !complete(d.Evidence) {
			return nil, errors.New("clearance requires individual image-specific evidence")
		}
		return nil, nil
	}
	if d.Kind == "block" || reviewedSeverity == "critical" || scannerSeverity == "critical" {
		return nil, errors.New("Critical or blocking finding")
	}
	if reviewedSeverity == "high" {
		if d.Kind != "exception" || !complete(d.Evidence, d.Owner, d.Tracking, d.Exposure, d.Control) {
			return nil, errors.New("High finding requires a complete exception")
		}
		scope := map[string]string{"advisory": o.Advisory, "source": attributed.Type + ":" + attributed.Source}
		if d.Key == "" || scope[d.Scope] != d.Key {
			return nil, errors.New("High exception members do not share the declared scope")
		}
		unfixed := len(o.FixedVersions) == 0 && (o.FixState == "not-fixed" || o.FixState == "wont-fix")
		if !unfixed && (c == nil || !c.FixDisputed) {
			return nil, errors.New("fixable or unresolved High blocks")
		}
		request := &FixRequest{
			Match: o.RawMatch, Ecosystem: attributed.Type, Advisory: attributed.Advisory,
			Name: attributed.Name, Source: attributed.Source, Installed: attributed.SourceVersion,
			ReportedFixed: o.FixedVersions,
		}
		if c != nil {
			request.VendorAdvisory = c.VendorAdvisory
			if attributed.Type == "deb" && c.VendorAdvisory != "" && c.VendorAdvisory != attributed.Advisory &&
				!slices.Contains(attributed.RelatedAdvisories, c.VendorAdvisory) {
				return nil, errors.New("Debian advisory alias is absent from the sealed finding")
			}
		}
		return request, nil
	}
	if d.Kind != "triage" || d.Scope != "family" || d.Key != attributed.Type+":"+attributed.Source ||
		!complete(d.Owner, d.Tracking) || d.ReviewBy == nil {
		return nil, errors.New("lower severity requires exact package-family triage with owner, tracking and review date")
	}
	return nil, nil
}

func EvaluateScan(build BuildReceipt, review ScanReview, reviewHash string, g Grant, binding Binding,
	grantHash string, reports map[string]GrypeReport, now time.Time) (EvaluationReceipt, []FixRequest, error) {
	receipt := EvaluationReceipt{}
	if review.Schema != ScanReviewSchema || review.Policy != ScanPolicy || review.Seal != g.Seal ||
		review.Seal.Binding != build.Binding || reviewHash != g.ScanReviewSHA256 ||
		review.DB != build.DB || review.DBMetadataSHA256 != build.Files["database.json"] ||
		len(review.Images) != len(imageRoles) || len(reports) != len(imageRoles) ||
		!complete(review.Reviewer, review.ReviewRecord) || strings.EqualFold(strings.TrimSpace(review.Reviewer), strings.TrimSpace(g.Owner)) ||
		review.Decisions == nil || review.Classifications == nil ||
		!utc(review.ReviewedAt) || !utc(review.ValidFrom) || !utc(review.ExpiresAt) ||
		review.ValidFrom.Before(review.ReviewedAt) || !review.ExpiresAt.After(review.ValidFrom) {
		return receipt, nil, errors.New("detached scan review does not bind the complete sealed build and grant")
	}
	if err := g.CheckImageReceipt(binding, build); err != nil {
		return receipt, nil, err
	}
	occurrences := map[matchIndex]Occurrence{}
	totals := map[string]Totals{}
	for _, role := range imageRoles {
		image := build.Images[role]
		expected := ReviewedImage{image.Digest, image.Archive, build.Files[role+".spdx.json"], build.Files[role+".syft.json"], build.Files[role+".grype.json"]}
		if review.Images[role] != expected {
			return receipt, nil, fmt.Errorf("detached review hash or digest mismatch for %s", role)
		}
		items, err := reports[role].Occurrences(role)
		if err != nil {
			return receipt, nil, err
		}
		total := Totals{Severity: map[string]int{}, FixState: map[string]int{}}
		for _, item := range items {
			occurrences[indexOf(item.RawMatch)] = item
			total.Severity[item.Severity]++
			total.FixState[item.FixState]++
		}
		totals[role] = total
	}

	classified := map[matchIndex]*Classification{}
	for i := range review.Classifications {
		c := &review.Classifications[i]
		key := indexOf(c.Match)
		item, present := occurrences[key]
		if !present || item.Hash != c.Match.Hash || classified[key] != nil {
			return receipt, nil, errors.New("extraneous, changed or duplicate individual classification")
		}
		classified[key] = c
	}
	receipt = EvaluationReceipt{Release: binding, GrantSHA256: grantHash, Scan: ScanDispositions{
		Policy: review.Policy, Reviewer: review.Reviewer, ReviewRecord: review.ReviewRecord, ReviewSHA256: reviewHash,
		DBMetadataSHA256: review.DBMetadataSHA256, Seal: review.Seal, DB: review.DB, Images: review.Images,
		ReviewedAt: review.ReviewedAt, ValidFrom: review.ValidFrom, ExpiresAt: review.ExpiresAt, Decisions: review.Decisions,
		RawMatches: make([]MatchDecision, 0, len(occurrences)), Totals: totals,
		AcceptedExposures: []AcceptedExposure{}, Owner: g.Owner, OwnerApprovedAt: g.ApprovedAt, FixChecks: []FixCheck{},
	}}
	if err := receipt.Check(g, binding, grantHash, now); err != nil {
		return EvaluationReceipt{}, nil, err
	}
	groups := map[[3]string]bool{}
	decisions := map[string]bool{}
	mapped := map[matchIndex]bool{}
	requests := []FixRequest{}
	for _, d := range review.Decisions {
		if !recordPattern.MatchString(d.ID) || decisions[d.ID] || !complete(d.Rationale) || len(d.Members) == 0 {
			return EvaluationReceipt{}, nil, errors.New("invalid or duplicate scan decision")
		}
		decisions[d.ID] = true
		if d.Kind == "exception" || d.Kind == "triage" {
			group := [3]string{d.Kind, d.Scope, d.Key}
			if groups[group] {
				return EvaluationReceipt{}, nil, errors.New("duplicate decision group scope")
			}
			groups[group] = true
		}
		multiplicity, memberHash := MatchMembership(d.Members)
		if d.Count != len(d.Members) || !maps.Equal(multiplicity, d.Multiplicity) || d.MembershipSHA256 != memberHash {
			return EvaluationReceipt{}, nil, errors.New("decision membership count, multiplicity or hash mismatch")
		}
		if d.Kind == "exception" {
			receipt.Scan.AcceptedExposures = append(receipt.Scan.AcceptedExposures, AcceptedExposure{
				HighAcceptance{d.ID, *d.ExpiresAt}, d.Exposure, d.Control, d.Owner, d.Tracking,
			})
		}
		var previous matchIndex
		for j, member := range d.Members {
			key := indexOf(member)
			item, present := occurrences[key]
			if !present || item.Hash != member.Hash || mapped[key] || (j > 0 && !previous.before(key)) {
				return EvaluationReceipt{}, nil, errors.New("changed, overlapping or unsorted raw-match membership")
			}
			mapped[key], previous = true, key
			classification := classified[key]
			attributed := item
			if classification != nil && classification.Attribution != nil {
				ref := *classification.Attribution
				target, ok := occurrences[indexOf(ref)]
				sameAdvisory := target.Advisory == item.Advisory || slices.Contains(target.RelatedAdvisories, item.Advisory) ||
					slices.Contains(item.RelatedAdvisories, target.Advisory)
				if !item.Disputed || !ok || target.Hash != ref.Hash || target.Role != item.Role ||
					target.Disputed || !sameAdvisory || (target.Type != "deb" && target.Type != "python") {
					return EvaluationReceipt{}, nil, errors.New("invalid package attribution for disputed raw match")
				}
				attributed = target
			}
			request, err := decisionFor(d, item, attributed, classification)
			if err != nil {
				return EvaluationReceipt{}, nil, fmt.Errorf("decision %s %s[%d]: %w", d.ID, key.role, key.row, err)
			}
			if request != nil {
				requests = append(requests, *request)
			}
			receipt.Scan.RawMatches = append(receipt.Scan.RawMatches, MatchDecision{item, d.ID, classification})
		}
	}
	if len(mapped) != len(occurrences) {
		return EvaluationReceipt{}, nil, errors.New("raw Grype report contains an omitted match")
	}
	slices.SortFunc(receipt.Scan.RawMatches, func(a, b MatchDecision) int {
		x, y := indexOf(a.RawMatch), indexOf(b.RawMatch)
		if x == y {
			return 0
		}
		if x.before(y) {
			return -1
		}
		return 1
	})
	return receipt, requests, nil
}

func ValidateFixChecks(requests []FixRequest, checks []FixCheck, since, now time.Time) error {
	if len(requests) != len(checks) {
		return errors.New("incomplete live fix-availability evidence")
	}
	for i, request := range requests {
		check := checks[i]
		got := check.Request
		if indexOf(got.Match) != indexOf(request.Match) || got.Match.Hash != request.Match.Hash ||
			got.Ecosystem != request.Ecosystem || got.Advisory != request.Advisory || got.VendorAdvisory != request.VendorAdvisory ||
			got.Name != request.Name || got.Source != request.Source || got.Installed != request.Installed ||
			!slices.Equal(got.ReportedFixed, request.ReportedFixed) ||
			check.CheckedAt.Before(since) || check.CheckedAt.After(now) || !complete(check.Detail) || len(check.Sources) == 0 {
			return errors.New("unbound live fix-availability evidence")
		}
		if check.Applicable {
			return fmt.Errorf("applicable fix invalidates High exception for %s %s", request.Advisory, request.Name)
		}
	}
	return nil
}
