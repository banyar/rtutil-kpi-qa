package config

import (
	"bufio"
	"os"
	"strconv"
	"strings"

	"git.frontiir.net/sa-dev/rtutil-kpi-qa/internal/store"
)

type Config struct {
	Listen         string
	RT, KPI        store.DSN
	TimeZone       string
	DestTable      string // default destination table; always writable
	RTRestURL      string // local RT for the test ticket builder
	RTRestToken    string
	CFIDs          []int // empty = resolve engine.AttributeNames by name
	LookupFields   []string
	ShowCF         []string
	DefaultWorkers int
	// FixInitialStatus: start Status from the first Status txn instead of
	// always "new" (prod bug B12). KPI_FIX_INITIAL_STATUS=0 reproduces prod.
	FixInitialStatus bool
}

// LoadDotEnv reads KEY=VALUE lines into the environment without overriding
// variables that are already set.
func LoadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(k), strings.Trim(strings.TrimSpace(v), `"'`)
		if _, set := os.LookupEnv(k); !set {
			os.Setenv(k, v)
		}
	}
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func list(k string) []string {
	var out []string
	for _, p := range strings.Split(os.Getenv(k), ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Writable reports whether runs may insert into table t: the configured
// destination table, or any table whose name contains "QA".
func (c Config) Writable(t string) bool {
	return t == c.DestTable || strings.Contains(strings.ToLower(t), "qa")
}

func Load() Config {
	rt := store.DSN{
		Host:     env("MYSQL_DB_HOST", "127.0.0.1"),
		Port:     env("MYSQL_DB_PORT", "3306"),
		User:     env("MYSQL_DB_USERNAME", "root"),
		Password: env("MYSQL_DB_PASSWORD", ""),
		Database: env("MYSQL_DB_DATABASE", "rt5"),
	}
	kpi := store.DSN{
		Host:     env("KPI_DB_HOST", rt.Host),
		Port:     env("KPI_DB_PORT", rt.Port),
		User:     env("KPI_DB_USERNAME", rt.User),
		Password: env("KPI_DB_PASSWORD", rt.Password),
		Database: env("KPI_DB_DATABASE", rt.Database),
	}
	c := Config{
		Listen:       env("LISTEN", "127.0.0.1:8787"),
		RT:           rt,
		KPI:          kpi,
		TimeZone:     env("RT_TIMEZONE", "Asia/Yangon"),
		DestTable:    env("KPI_DEST_TABLE", "KPITrackingUpdate"),
		RTRestURL:    env("RT_REST_URL", env("RT_BASE_URL", "http://127.0.0.1:8084")),
		RTRestToken:  env("RT_REST_TOKEN", env("RT_TOKEN", "")),
		LookupFields: list("KPI_LOOKUP_FIELDS"),
		ShowCF:       list("KPI_SHOW_CF"),
	}
	for _, s := range list("KPI_CF_IDS") {
		if n, err := strconv.Atoi(s); err == nil {
			c.CFIDs = append(c.CFIDs, n)
		}
	}
	c.DefaultWorkers, _ = strconv.Atoi(env("KPI_WORKERS", "4"))
	c.FixInitialStatus = env("KPI_FIX_INITIAL_STATUS", "1") != "0"
	return c
}
