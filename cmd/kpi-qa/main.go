// kpi-qa: web UI (and a small CLI) for QA-testing rtutil's `kpi process`.
//
//	kpi-qa                                   # web UI on $LISTEN (default 127.0.0.1:8787)
//	kpi-qa run --ticket-id 123,456 --dry-run --format csv
//	kpi-qa run --from "2026-12-01 14:00:00" --to "2026-12-01 14:59:59" --workers 8 --dest KPITracking_QA
package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/config"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/engine"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/runner"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/store"
	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/web"
	"gorm.io/gorm"
)

func main() {
	config.LoadDotEnv(".env")
	cfg := config.Load()

	loc, err := time.LoadLocation(cfg.TimeZone)
	if err != nil {
		log.Fatalf("timezone %q: %v", cfg.TimeZone, err)
	}
	rt, err := store.Open(cfg.RT, 40)
	if err != nil {
		log.Fatalf("RT DB %s: %v", cfg.RT.Safe(), err)
	}
	kpi := rt
	if cfg.KPI != cfg.RT {
		if kpi, err = store.Open(cfg.KPI, 40); err != nil {
			log.Fatalf("KPI DB %s: %v", cfg.KPI.Safe(), err)
		}
	}

	defaults, err := defaultKPIConfig(cfg, rt)
	if err != nil {
		log.Fatal(err)
	}
	rn := &runner.Runner{RT: rt, KPI: kpi, Location: loc}

	if len(os.Args) > 1 && os.Args[1] == "run" {
		os.Exit(cli(os.Args[2:], cfg, defaults, rn))
	}

	srv := &web.Server{Cfg: cfg, Defaults: defaults, Runner: rn}
	log.Printf("RT DB %s | KPI DB %s | default dest table %s", cfg.RT.Safe(), cfg.KPI.Safe(), cfg.DestTable)
	log.Printf("open http://%s", cfg.Listen)
	log.Fatal(http.ListenAndServe(cfg.Listen, srv.Handler()))
}

// defaultKPIConfig resolves the five attribute CFs by name when KPI_CF_IDS is
// not set (the CF IDs differ between RT instances).
func defaultKPIConfig(cfg config.Config, db *gorm.DB) (engine.Config, error) {
	c := engine.Config{CustomFieldIDs: cfg.CFIDs, LookupFields: cfg.LookupFields, ShowCF: cfg.ShowCF, FixInitialStatus: cfg.FixInitialStatus}
	if len(c.CustomFieldIDs) == 0 {
		cfs, err := store.CFsByName(db, engine.AttributeNames)
		if err != nil {
			return c, err
		}
		seen := map[string]bool{}
		for _, cf := range cfs { // ordered Name, Disabled, id → first enabled ticket CF wins
			if cf.LookupType != "RT::Queue-RT::Ticket" || cf.Disabled || seen[cf.Name] {
				continue
			}
			seen[cf.Name] = true
			c.CustomFieldIDs = append(c.CustomFieldIDs, cf.ID)
		}
	}
	if len(c.LookupFields) == 0 {
		for _, id := range c.CustomFieldIDs {
			c.LookupFields = append(c.LookupFields, strconv.Itoa(id))
		}
		c.LookupFields = append(c.LookupFields, "Status", "Queue")
	}
	if c.ShowCF == nil {
		for _, id := range c.CustomFieldIDs {
			c.ShowCF = append(c.ShowCF, strconv.Itoa(id))
		}
	}
	return c, nil
}

func cli(args []string, cfg config.Config, defaults engine.Config, rn *runner.Runner) int {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	ids := fs.String("ticket-id", "", "comma-separated ticket IDs (overrides --from/--to)")
	from := fs.String("from", "", "from, local time YYYY-MM-DD HH:MM:SS")
	to := fs.String("to", "", "to, local time YYYY-MM-DD HH:MM:SS")
	lookup := fs.String("lookup", "LastUpdated", "ticket date column")
	workers := fs.Int("workers", cfg.DefaultWorkers, "concurrent tickets")
	dry := fs.Bool("dry-run", false, "calculate only, do not insert")
	dest := fs.String("dest", cfg.DestTable, "destination table")
	format := fs.String("format", "", "print records as csv or json")
	fs.Parse(args)

	req := runner.Request{From: *from, To: *to, Lookup: *lookup, Workers: *workers, DryRun: *dry, DestTable: *dest, Config: defaults}
	for _, s := range strings.Split(*ids, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			req.TicketIDs = append(req.TicketIDs, n)
		}
	}
	if !req.DryRun && !cfg.Writable(req.DestTable) {
		fmt.Fprintf(os.Stderr, "refusing to write to %q (only %q or tables whose name contains QA)\n", req.DestTable, cfg.DestTable)
		return 2
	}
	run := rn.Execute(req)
	switch *format {
	case "json":
		json.NewEncoder(os.Stdout).Encode(web.ExportRun(run))
	case "csv":
		w := csv.NewWriter(os.Stdout)
		w.Write([]string{"TktId", "Seq", "TxnId", "TxnGroup", "Emitted", "Insert", "Field", "FromValue", "ToValue", "FromDatetime", "ToDatetime", "Duration", "TktStatus", "ServiceGroup", "RootCause", "SuspectedAreaOfIssue", "RootCauseCategory", "ServiceRootCause"})
		for _, t := range run.Tickets {
			for _, r := range t.Records {
				v := web.View(r)
				w.Write([]string{strconv.Itoa(v.TktId), strconv.Itoa(r.Seq), strconv.Itoa(r.TxnID), strconv.Itoa(r.TxnGroup), strconv.FormatBool(r.Emitted), r.Insert, v.Field, v.FromValue, v.ToValue, v.FromDatetime, v.ToDatetime, v.Duration, v.TktStatus, v.ServiceGroup, v.RootCause, v.SuspectedAreaOfIssue, v.RootCauseCategory, v.ServiceRootCause})
			}
		}
		w.Flush()
	}
	for _, t := range run.Tickets {
		if t.Error != "" || t.Panic != "" {
			fmt.Fprintf(os.Stderr, "ticket %d: %s%s\n", t.TicketID, t.Error, t.Panic)
		}
	}
	fmt.Fprintln(os.Stderr, run.Summary.Line)
	return run.Summary.ExitCode
}
