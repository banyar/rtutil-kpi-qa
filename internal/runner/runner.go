// Package runner processes a batch of tickets with a bounded worker pool,
// per-ticket panic recovery and a summary (QA plan items 2–6).
package runner

import (
	"fmt"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"git.frontiir.net/sa-dev/rtdatacore/pkg/core/domain/entities"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/engine"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/store"
	"gorm.io/gorm"
)

type Request struct {
	TicketIDs []int         `json:"ticketIds"`
	From      string        `json:"from"` // local time, "2006-01-02 15:04:05"
	To        string        `json:"to"`
	Lookup    string        `json:"lookup"`
	Workers   int           `json:"workers"`
	DryRun    bool          `json:"dryRun"`
	DestTable string        `json:"destTable"`
	Config    engine.Config `json:"config"`
}

type TicketResult struct {
	*engine.Result
	Subject   string `json:"subject"`
	Status    string `json:"status"`
	TxnCount  int    `json:"txnCount"`
	Error     string `json:"error,omitempty"`
	ElapsedMs int64  `json:"elapsedMs"`
}

type Summary struct {
	Tickets       int    `json:"tickets"`
	Records       int    `json:"records"`       // emitted rows (what prod would insert)
	HiddenRecords int    `json:"hiddenRecords"` // CF rows not in showcf
	Inserted      int    `json:"inserted"`
	Duplicate     int    `json:"duplicate"`
	Failed        int    `json:"failed"`       // insert errors other than 1062
	TicketErrors  int    `json:"ticketErrors"` // load errors / recovered panics
	ProdPanics    int    `json:"prodPanics"`   // tickets that would panic in prod
	Warnings      int    `json:"warnings"`
	ExitCode      int    `json:"exitCode"`
	Status        string `json:"status"`
	ElapsedMs     int64  `json:"elapsedMs"`
	Line          string `json:"line"`
}

type Run struct {
	ID        string          `json:"id"`
	StartedAt time.Time       `json:"startedAt"`
	Request   Request         `json:"request"`
	WindowUTC [2]string       `json:"windowUtc,omitempty"`
	Summary   Summary         `json:"summary"`
	Tickets   []*TicketResult `json:"tickets"`
	Error     string          `json:"error,omitempty"`
}

type Runner struct {
	RT, KPI  *gorm.DB
	Location *time.Location
}

func (r *Runner) Execute(req Request) *Run {
	run := &Run{ID: time.Now().Format("20060102-150405.000"), StartedAt: time.Now(), Request: req, Tickets: []*TicketResult{}}
	start := time.Now()
	defer func() { run.Summary.ElapsedMs = time.Since(start).Milliseconds() }()

	fail := func(err error) *Run {
		run.Error = err.Error()
		run.Summary.ExitCode, run.Summary.Status = 1, "failed"
		run.Summary.Line = "status=failed error=" + err.Error()
		return run
	}

	if !req.DryRun {
		if err := store.ValidIdent(req.DestTable); err != nil {
			return fail(err)
		}
	}
	if len(req.Config.CustomFieldIDs) == 0 {
		return fail(fmt.Errorf("customfieldlist is empty"))
	}

	var tickets []entities.TicketMeta
	var err error
	if len(req.TicketIDs) > 0 {
		tickets, err = store.TicketsByID(r.RT, req.TicketIDs)
	} else {
		from, e1 := time.ParseInLocation(time.DateTime, strings.TrimSpace(req.From), r.Location)
		to, e2 := time.ParseInLocation(time.DateTime, strings.TrimSpace(req.To), r.Location)
		if e1 != nil || e2 != nil { // QA plan A8: prod silently continues with zero time
			return fail(fmt.Errorf("from/to must be YYYY-MM-DD HH:MM:SS"))
		}
		run.WindowUTC = [2]string{from.UTC().Format(time.DateTime), to.UTC().Format(time.DateTime)}
		tickets, err = store.TicketsByRange(r.RT, from, to, req.Lookup)
	}
	if err != nil {
		return fail(err)
	}

	lk, err := store.LoadLookups(r.RT, req.Config.CustomFieldIDs)
	if err != nil {
		return fail(err)
	}

	workers := req.Workers
	if workers < 1 {
		workers = 1
	}
	if workers > 32 {
		workers = 32
	}

	jobs := make(chan entities.TicketMeta)
	results := make(chan *TicketResult, len(tickets))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				results <- r.processTicket(t, req, lk)
			}
		}()
	}
	for _, t := range tickets {
		jobs <- t
	}
	close(jobs)
	wg.Wait()
	close(results)

	for tr := range results {
		run.Tickets = append(run.Tickets, tr)
	}
	sort.Slice(run.Tickets, func(i, j int) bool { return run.Tickets[i].TicketID < run.Tickets[j].TicketID })

	s := &run.Summary
	s.Tickets = len(run.Tickets)
	for _, tr := range run.Tickets {
		if tr.Error != "" || tr.Panic != "" {
			s.TicketErrors++
		}
		s.Warnings += len(tr.Warnings)
		for _, w := range tr.Warnings {
			if w.Kind == "ProdPanic" {
				s.ProdPanics++
				break
			}
		}
		for _, rec := range tr.Records {
			if !rec.Emitted {
				s.HiddenRecords++
				continue
			}
			s.Records++
			switch rec.Insert {
			case "inserted":
				s.Inserted++
			case "duplicate":
				s.Duplicate++
			case "failed":
				s.Failed++
			}
		}
	}
	switch {
	case s.Failed > 0 || s.TicketErrors > 0:
		s.ExitCode, s.Status = 1, "done_with_errors"
	default:
		s.ExitCode, s.Status = 0, "done"
	}
	mode := "write"
	if req.DryRun {
		mode = "dry-run"
	}
	s.Line = fmt.Sprintf("status=%s mode=%s tickets=%d records=%d inserted=%d duplicate=%d failed=%d ticket_errors=%d prod_panics=%d hidden_cf=%d exit=%d",
		s.Status, mode, s.Tickets, s.Records, s.Inserted, s.Duplicate, s.Failed, s.TicketErrors, s.ProdPanics, s.HiddenRecords, s.ExitCode)
	return run
}

func (r *Runner) processTicket(t entities.TicketMeta, req Request, lk engine.Lookups) (tr *TicketResult) {
	start := time.Now()
	tr = &TicketResult{Result: &engine.Result{TicketID: t.ID, Records: []*engine.Record{}, Warnings: []engine.Warning{}}, Subject: t.Subject, Status: t.Status}
	defer func() {
		if p := recover(); p != nil {
			tr.Panic = fmt.Sprint(p)
			tr.Stack = string(debug.Stack())
		}
		tr.ElapsedMs = time.Since(start).Milliseconds()
	}()

	in, err := LoadInput(r.RT, t, req.Config)
	if err != nil {
		tr.Error = err.Error()
		return tr
	}
	tr.TxnCount = len(in.Txns)
	tr.Result = engine.Calculate(in, req.Config, lk)

	for _, rec := range tr.Records {
		switch {
		case !rec.Emitted:
			rec.Insert = "skipped"
		case req.DryRun:
			rec.Insert = "dry-run"
		default:
			k := rec.KPI
			res, err := store.Insert(r.KPI, req.DestTable, &k)
			rec.Insert = res
			if err != nil {
				rec.InsertError = err.Error()
			}
		}
	}
	return tr
}

func LoadInput(db *gorm.DB, t entities.TicketMeta, cfg engine.Config) (engine.Input, error) {
	txns, err := store.Transactions(db, t.ID, cfg.LookupFields)
	if err != nil {
		return engine.Input{}, fmt.Errorf("transactions: %w", err)
	}
	ocfvs, err := store.OCFVs(db, t.ID, cfg.CustomFieldIDs)
	if err != nil {
		return engine.Input{}, fmt.Errorf("custom field values: %w", err)
	}
	return engine.Input{Ticket: t, Txns: txns, OCFVs: ocfvs}, nil
}
