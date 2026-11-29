package j9aharness

import (
	"errors"
	"slices"
	"time"
)

type period struct {
	Rate    string `json:"rate"`
	Seconds int    `json:"seconds"`
	Count   int    `json:"count"`
}

type rawSchedule struct {
	RunID    string   `json:"run_id"`
	Seed     int64    `json:"seed"`
	OriginNS int64    `json:"origin_ns"`
	WarmupNS int64    `json:"warmup_end_ns"`
	HoldNS   int64    `json:"hold_end_ns"`
	StopNS   int64    `json:"stop_ns"`
	Count    int      `json:"count"`
	Bound    int      `json:"population_bound"`
	Cap      int      `json:"cap"`
	Timeout  string   `json:"request_timeout"`
	Journal  string   `json:"dispatch_journal"`
	Periods  []period `json:"periods"`
}

type rawDrain struct {
	Status         string  `json:"status"`
	Classification string  `json:"classification"`
	Check          string  `json:"check_status"`
	Admitted       int     `json:"admitted"`
	Succeeded      int     `json:"succeeded"`
	Unpublished    int     `json:"unpublished"`
	Claimed        int     `json:"claimed"`
	Seconds        float64 `json:"drain_seconds"`
	StartQuiet     int64   `json:"quiet_start_upper_mono_ns"`
	EndQuiet       int64   `json:"quiet_end_lower_mono_ns"`
}

type rawChecker struct {
	Status string   `json:"status"`
	Valid  bool     `json:"valid"`
	IDs    []string `json:"workflow_ids"`
}

type rawSnapshot struct {
	Snapshot struct {
		Workflows struct {
			Count int `json:"count"`
			Rows  []struct {
				ID    string `json:"workflow_id"`
				State string `json:"state"`
			} `json:"rows"`
		} `json:"engine.workflow_executions"`
	} `json:"Snapshot"`
}

// The host separately replays the complete J2 journal and checker through
// their pinned tooling. This check also binds critical schedule, verdict
// and population values directly to the raw inputs in the Go verifier.
func verifyRawWorkflow(root string, w WorkflowEvidence) error {
	var schedule rawSchedule
	if err := getMember(root, w.RawDir+"/schedule.json", &schedule); err != nil {
		return err
	}
	if schedule.RunID != w.RunID || schedule.Seed != w.Seed || schedule.OriginNS != w.OriginNS ||
		schedule.WarmupNS-schedule.OriginNS != int64(120*time.Second) ||
		schedule.HoldNS-schedule.WarmupNS != int64(1800*time.Second) ||
		schedule.StopNS != w.StopNS || schedule.StopNS-schedule.HoldNS != int64(300*time.Second) ||
		schedule.Count != ABound || schedule.Bound != ABound || schedule.Cap != 16 || schedule.Timeout != "10s" ||
		schedule.Journal != "j2.dispatch-journal.v1" ||
		!slices.Equal(schedule.Periods, []period{{"7.136100570066256", 1920, 13702}, {"24.33102566649034", 300, 7300}}) {
		return errors.New("raw J2 schedule differs from the registered comparison")
	}
	var drain rawDrain
	if err := getMember(root, w.RawDir+"/drain-result.json", &drain); err != nil {
		return err
	}
	if drain.Admitted != w.Admitted || drain.Succeeded != w.Succeeded ||
		drain.Unpublished != w.Unpublished || drain.Claimed != w.ActiveClaims ||
		time.Duration(drain.Seconds*float64(time.Second)+0.5) != time.Duration(w.DrainNS) {
		return errors.New("raw J2 drain counts or durations differ")
	}
	switch w.Drain {
	case "pass":
		if drain.Status != "PASS" || drain.EndQuiet-drain.StartQuiet != w.QuietNS {
			return errors.New("raw passing cut disagrees with the quiet proof")
		}
	case "drain_failure":
		if drain.Status != "FAIL" || drain.Check != "PASS" || drain.Classification != "drain_failure" {
			return errors.New("raw expiry lacks an independent checker pass")
		}
	}
	var checker rawChecker
	if err := getMember(root, w.RawDir+"/live-checker.json", &checker); err != nil {
		return err
	}
	if checker.Status != "PASS" || !checker.Valid || len(checker.IDs) != w.Admitted {
		return errors.New("raw J2 checker verdict or population differs")
	}
	var snapshot rawSnapshot
	if err := getMember(root, w.RawDir+"/snapshot.json", &snapshot); err != nil {
		return err
	}
	cut := snapshot.Snapshot.Workflows
	if cut.Count != w.Admitted || len(cut.Rows) != cut.Count {
		return errors.New("raw checked snapshot population differs")
	}
	ids := make([]string, 0, cut.Count)
	succeeded := 0
	for _, row := range cut.Rows {
		if row.ID == "" {
			return errors.New("raw J2 snapshot contains an empty workflow identity")
		}
		ids = append(ids, row.ID)
		if row.State == "SUCCEEDED" {
			succeeded++
		}
	}
	slices.Sort(checker.IDs)
	slices.Sort(ids)
	if succeeded != w.Succeeded || !slices.Equal(ids, checker.IDs) || len(slices.Compact(ids)) != cut.Count {
		return errors.New("independent checker and checked snapshot workflow identities differ")
	}
	return nil
}
