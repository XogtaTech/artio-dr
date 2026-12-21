package readiness

import "testing"

// Every report carries the proxy the daemon's clients go through, or null.
func TestTheReportRecordsTheProxy(t *testing.T) {
	proxy := "proxy.corp:3128"
	service := &Service{Store: &MemoryStore{}, Proxy: &proxy}
	report, _ := service.Report()
	if report.Proxy == nil || *report.Proxy != proxy {
		t.Fatalf("report proxy %v", report.Proxy)
	}
	direct, _ := (&Service{Store: &MemoryStore{}}).Report()
	if direct.Proxy != nil {
		t.Fatalf("no proxy, report proxy %v", *direct.Proxy)
	}
}
