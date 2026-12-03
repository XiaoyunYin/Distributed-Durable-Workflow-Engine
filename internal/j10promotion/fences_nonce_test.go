package j10promotion

import (
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/restoreledger"
)

func TestR512ResultAttribution(t *testing.T) {
	stale := restoreledger.ClaimRef{NodeID: "pure.echo", Attempt: 1, TokenSHA256: hash("lost")}
	replacement := stale
	replacement.TokenSHA256 = hash("replacement")
	op := restoreledger.Exchange{Operation: restoreledger.Operation{Claim: &stale}, OutcomeSync: 1,
		Outcome: &restoreledger.Outcome{Disposition: restoreledger.Rejected, HTTPStatus: 409, Code: "STALE_ATTEMPT"}}
	freshRow := j7fences.WorkerRow{Claim: replacement, RowsSHA: hash("live attempt")}
	oldResult := j7fences.WorkerRow{Claim: stale, RowsSHA: hash("lost result")}
	legacy := j7fences.PromotionState{Revision: 5, RowsSHA: hash("before"), Claim: &replacement}
	before := legacy
	before.WorkerRows = &j7fences.WorkerRows{Attempts: []j7fences.WorkerRow{freshRow}, Results: []j7fences.WorkerRow{}}

	t.Run("clean denial", func(t *testing.T) {
		if applied, err := outcomeMatchesWorker(op, j7fences.PromotionMutation{Before: before, After: before}, stale); applied || err != nil {
			t.Fatalf("clean rejection = applied %t, err %v", applied, err)
		}
	})
	t.Run("unrelated churn", func(t *testing.T) {
		after := before
		after.RowsSHA = hash("unrelated rows changed")
		if applied, err := outcomeMatchesWorker(op, j7fences.PromotionMutation{Before: before, After: after}, stale); applied || err == nil || !strings.Contains(err.Error(), "ambiguous worker outcome") {
			t.Fatalf("unrelated churn must be ambiguous: applied %t, err %v", applied, err)
		}
	})
	t.Run("another claim changed", func(t *testing.T) {
		after := before
		after.RowsSHA = hash("replacement row changed")
		changed := freshRow
		changed.RowsSHA = hash("replacement heartbeat")
		after.WorkerRows = &j7fences.WorkerRows{Attempts: []j7fences.WorkerRow{changed}, Results: []j7fences.WorkerRow{}}
		if applied, err := outcomeMatchesWorker(op, j7fences.PromotionMutation{Before: before, After: after}, stale); applied || err == nil {
			t.Fatalf("replacement churn must be ambiguous: applied %t, err %v", applied, err)
		}
	})
	t.Run("attributed result despite denial", func(t *testing.T) {
		after := before
		after.RowsSHA = hash("lost result and other changes")
		after.WorkerRows = &j7fences.WorkerRows{Attempts: []j7fences.WorkerRow{freshRow}, Results: []j7fences.WorkerRow{oldResult}}
		if applied, err := outcomeMatchesWorker(op, j7fences.PromotionMutation{Before: before, After: after}, stale); !applied || err != nil {
			t.Fatalf("lost result was not attributed: applied %t, err %v", applied, err)
		}
	})
	t.Run("v1 historical verdict", func(t *testing.T) {
		after := legacy
		after.RowsSHA = hash("unrelated rows changed")
		if applied, err := outcomeMatchesWorker(op, j7fences.PromotionMutation{Before: legacy, After: after}, stale); !applied || err != nil {
			t.Fatalf("v1 replay changed the recorded verdict: applied %t, err %v", applied, err)
		}
	})
}

func TestR511V2FenceEvidenceBinding(t *testing.T) {
	cells := Cells(false)
	f := newFixture(t, cells[len(cells)-1], true, false, false).e.fences
	snapshot := f.Lost.Source
	snapshot.Lease.LeaseNonce = "57fff958-feda-4c33-83aa-7b5daa7d90cb"
	snapshot.WorkerRows = &j7fences.WorkerRows{Results: []j7fences.WorkerRow{},
		Attempts: []j7fences.WorkerRow{{Claim: *snapshot.Claim, RowsSHA: hash("source attempt")}}}
	if err := checkFenceState(snapshot, snapshot.Scope, snapshot.Database, true); err != nil {
		t.Fatal(err)
	}
	missing := snapshot
	missing.Lease.LeaseNonce = ""
	if err := checkFenceState(missing, snapshot.Scope, snapshot.Database, true); err == nil {
		t.Fatal("v2 state accepted a missing nonce")
	}
	if err := checkFenceState(snapshot, snapshot.Scope, snapshot.Database, false); err == nil {
		t.Fatal("v1 state accepted a v2 splice")
	}
	ref := snapshot.Lease
	ref.LeaseNonce = "763a177f-5852-4efa-9124-887c77c82f7b"
	if sameLeaseReference(ref, snapshot.Lease) {
		t.Fatal("same owner and epoch from another issuance compared equal")
	}
	e := restoreledger.Exchange{Operation: restoreledger.Operation{Lease: &ref},
		Outcome: &restoreledger.Outcome{Disposition: restoreledger.Rejected, Code: "LEASE_NOT_OWNED"}}
	if _, err := outcomeMatchesOwner(e, j7fences.PromotionMutation{Before: snapshot, After: snapshot}, snapshot.Lease); err == nil {
		t.Fatal("owner challenge accepted a reference from a different issuance")
	}
}

func TestR511V2BundleReplay(t *testing.T) {
	cells := Cells(false)
	var passing []Verdict
	var unsafe Verdict
	for _, variant := range []string{"clean", "clean different owner", "missing nonce", "substituted nonce", "ambiguous worker churn", "attributed worker write"} {
		t.Run(variant, func(t *testing.T) {
			cell := cells[len(cells)-1]
			if variant == "clean different owner" {
				cell = cells[len(cells)-2]
			}
			f := newFixture(t, cell, true, false, false)
			evidence := &f.e
			fences, lost := &evidence.fences, evidence.fences.Lost
			evidence.journal.Header.Schema, fences.Schema = restoreledger.NonceSchema, NonceFencesSchema
			baselineNonce := "57fff958-feda-4c33-83aa-7b5daa7d90cb"
			lostNonce := "763a177f-5852-4efa-9124-887c77c82f7b"
			freshNonce := "24221d78-6034-4e38-b800-cc7b8011e989"
			for _, sample := range []*j7fences.PromotionState{&fences.Source, &fences.Replayed, &fences.Promoted,
				&lost.Source, &fences.Stale.Before, &fences.Stale.After, &fences.Fresh.Before, &fences.Fresh.After,
				&lost.Stale.Before, &lost.Stale.After, &lost.Fresh.Before, &lost.Fresh.After} {
				sample.WorkerRows = &j7fences.WorkerRows{Attempts: []j7fences.WorkerRow{}, Results: []j7fences.WorkerRow{}}
				if sample.Claim != nil {
					sample.WorkerRows.Attempts = append(sample.WorkerRows.Attempts, j7fences.WorkerRow{
						Claim: *sample.Claim, RowsSHA: sample.RowsSHA, ResultRecorded: sample.ResultRecorded})
				}
			}
			fences.Source.Lease.LeaseNonce, fences.Replayed.Lease.LeaseNonce, fences.Promoted.Lease.LeaseNonce = baselineNonce, baselineNonce, baselineNonce
			fences.Stale.Before.Lease.LeaseNonce, fences.Stale.After.Lease.LeaseNonce = freshNonce, freshNonce
			fences.Fresh.Before.Lease.LeaseNonce, fences.Fresh.After.Lease.LeaseNonce = freshNonce, freshNonce
			lost.Stale.Before.Lease.LeaseNonce, lost.Stale.After.Lease.LeaseNonce = freshNonce, freshNonce
			lost.Fresh.Before.Lease.LeaseNonce, lost.Fresh.After.Lease.LeaseNonce = freshNonce, freshNonce
			lost.Source.Lease.LeaseNonce = lostNonce
			for _, event := range f.events {
				if event.Send != nil && event.Send.Lease != nil {
					switch event.Send.RequestID {
					case fences.Stale.Request:
						event.Send.Lease.LeaseNonce = lostNonce
						if variant == "substituted nonce" {
							event.Send.Lease.LeaseNonce = freshNonce
						}
					case fences.Fresh.Request:
						event.Send.Lease.LeaseNonce = freshNonce
					}
				}
				if event.Outcome != nil && event.Outcome.Lease != nil {
					switch event.Outcome.RequestID {
					case lost.Acquire:
						event.Outcome.Lease.LeaseNonce = lostNonce
					case fences.Reissue:
						event.Outcome.Lease.LeaseNonce = freshNonce
					}
				}
			}
			want := "PASS"
			switch variant {
			case "missing nonce":
				lost.Source.Lease.LeaseNonce = ""
				want = "INVALID"
			case "substituted nonce":
				want = "INVALID"
			case "ambiguous worker churn":
				lost.Stale.After.RowsSHA = hash("unrelated transport churn")
				lost.Fresh.Before.RowsSHA = lost.Stale.After.RowsSHA
				want = "INVALID"
			case "attributed worker write":
				result := j7fences.WorkerRow{Claim: *lost.Source.Claim, RowsSHA: hash("persisted lost claim result")}
				lost.Stale.After.WorkerRows.Results = append(lost.Stale.After.WorkerRows.Results, result)
				lost.Fresh.Before.WorkerRows.Results = append(lost.Fresh.Before.WorkerRows.Results, result)
				lost.Fresh.After.WorkerRows.Results = append(lost.Fresh.After.WorkerRows.Results, result)
				lost.Stale.After.RowsSHA = hash("attributable result with other churn")
				lost.Fresh.Before.RowsSHA = lost.Stale.After.RowsSHA
				want = "UNSAFE"
			}
			dir := t.TempDir()
			verdict, err := Verify(dir, f.bundle(dir))
			if verdict.Status != want || (err == nil) != (want == "PASS") {
				t.Fatalf("wanted %s, got %s (%v)", want, verdict.Status, err)
			}
			if want == "PASS" && (!verdict.Fences.ReusedEpoch || verdict.Fences.ReusedReference ||
				verdict.Fences.StaleOwnerApplied || verdict.Fences.StaleWorkerApplied ||
				verdict.Effects.Admissions != 1 || verdict.Effects.Mutations != 1 || verdict.Effects.Receipts != 1) {
				t.Fatalf("incorrect v2 fence or sink witness: %+v, %+v", verdict.Fences, verdict.Effects)
			}
			if verdict.Status == "PASS" {
				passing = append(passing, verdict)
			}
			if verdict.Status == "UNSAFE" {
				unsafe = verdict
			}
		})
	}
	if len(passing) != 2 || CampaignFencing(passing) != "D15_REVIEW" ||
		CampaignFencing(passing[1:]) != "UNTESTED_OPEN" || CampaignFencing([]Verdict{passing[1], unsafe}) != "TRIGGER_J17" {
		t.Fatal("v2 fencing must reach D15 with both cases, stay open with one, and trigger J17 on unsafe evidence")
	}
}
