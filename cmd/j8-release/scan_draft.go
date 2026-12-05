package main

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"time"

	"durable-agent-execution-engine/internal/j8release"
)

// checkScanReviewDraft reports local diagnostics only. The evaluator's receipt
// and the incomplete, in-memory grant used to exercise it are never emitted.
func checkScanReviewDraft(dir, path string) error {
	review, hash, err := j8release.ReadScanReview(path)
	if err != nil {
		return err
	}
	if review.Reviewer != "" || review.ReviewRecord != "" {
		return errors.New("draft must leave reviewer and review record empty")
	}
	now := time.Now().UTC()
	build, err := j8release.VerifySeal(dir, review.Seal, now)
	if err != nil {
		return err
	}

	reports := map[string]j8release.GrypeReport{}
	occurrences := map[string][]j8release.Occurrence{}
	for _, role := range []string{"runtime", "worker"} {
		report, err := j8release.ReadJSON[j8release.GrypeReport](filepath.Join(dir, role+".grype.json"))
		if err != nil {
			return err
		}
		rows, err := report.Occurrences(role)
		if err != nil {
			return err
		}
		sealed, err := j8release.ReadJSON[[]j8release.Occurrence](filepath.Join(dir, role+".matches.json"))
		if err != nil || !reflect.DeepEqual(rows, sealed) {
			return fmt.Errorf("%s matches inventory differs from the sealed raw report", role)
		}
		reports[role], occurrences[role] = report, rows
	}

	grant := j8release.Grant{Seal: review.Seal, ScanReviewSHA256: hash, Owner: "draft-check-owner",
		ApprovedAt: review.ValidFrom}
	seen := map[string]map[int]bool{"runtime": {}, "worker": {}}
	count := 0
	for _, decision := range review.Decisions {
		multiplicity, memberHash := j8release.MatchMembership(decision.Members)
		if decision.Count != len(decision.Members) || !maps.Equal(multiplicity, decision.Multiplicity) ||
			decision.MembershipSHA256 != memberHash {
			return fmt.Errorf("draft membership mismatch for %s", decision.ID)
		}
		var previousRole string
		previousIndex := -1
		for _, member := range decision.Members {
			rows := occurrences[member.Role]
			if member.Index == nil || *member.Index < 0 || *member.Index >= len(rows) ||
				rows[*member.Index].Hash != member.Hash || seen[member.Role][*member.Index] ||
				member.Role < previousRole || member.Role == previousRole && *member.Index <= previousIndex {
				return fmt.Errorf("changed, overlapping or unsorted draft membership for %s", decision.ID)
			}
			seen[member.Role][*member.Index] = true
			previousRole, previousIndex = member.Role, *member.Index
			count++
		}
		if decision.Kind == "exception" && decision.ExpiresAt != nil {
			grant.HighAcceptances = append(grant.HighAcceptances, j8release.HighAcceptance{
				GroupID: decision.ID, ExpiresAt: *decision.ExpiresAt,
			})
		}
	}
	if count != len(occurrences["runtime"])+len(occurrences["worker"]) {
		return errors.New("draft omits raw Grype matches")
	}

	review.Reviewer, review.ReviewRecord = "draft-check-reviewer", "draft-check-record"
	binding := build.Binding
	binding.Run = "" // No release workflow exists for this offline check.
	_, requests, policyErr := j8release.EvaluateScan(build, review, hash, grant, binding, hash, reports, now)
	result := struct {
		VerifiedMembers, Decisions, FixChecksNeeded int
		FirstPolicyError                            string
	}{VerifiedMembers: count, Decisions: len(review.Decisions), FixChecksNeeded: len(requests)}
	if policyErr != nil {
		result.FirstPolicyError = policyErr.Error()
	}
	return write(result)
}
