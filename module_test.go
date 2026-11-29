package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"gopkg.in/yaml.v3"

	"github.com/prusa3d/prusa-connect/sdk/busapi"
	"github.com/prusa3d/prusa-connect/sdk/deviceapi"
	"github.com/prusa3d/prusa-connect/sdk/event"
	"github.com/prusa3d/prusa-connect/sdk/manifest"
	"github.com/prusa3d/prusa-connect/sdk/routesapi"

	"github.com/jamiesinn/connect-otel/internal/otlpexport"
)

func benchPrinter() deviceapi.Device {
	return deviceapi.Device{
		Kind: "printer", ID: "mk4-1", Name: "Bench MK4", Vendor: "Prusa", Model: "MK4S", Connected: true,
		State: map[string]json.RawMessage{
			"/tools/0/nozzle_temp": json.RawMessage(`214.8`),
			"/state":               json.RawMessage(`"PRINTING"`),
			"/job/display":         json.RawMessage(`"benchy.gcode"`),
			"/tools/0/active":      json.RawMessage(`true`),
		},
	}
}

var bench = map[string]string{
	"prusa.device.id":     "mk4-1",
	"prusa.device.name":   "Bench MK4",
	"prusa.device.vendor": "Prusa",
	"prusa.device.model":  "MK4S",
}

func TestTelemetryExportedAsGauges(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)

	params := h.subscribed()
	for _, want := range followed {
		if !strings.Contains(strings.Join(params.Types, " "), want) {
			t.Errorf("subscription types %v missing %s", params.Types, want)
		}
	}

	if params.Principal != "" {
		t.Errorf("subscribed as %q, want the module itself", params.Principal)
	}

	h.send(busapi.Window{Telemetry: []json.RawMessage{sample(t, "/temperature/bed", 60.5)}, Cursor: "c1"})

	eventually(t, "bed temperature", func() bool {
		m := h.collector.lastMetric("prusa.connect.temperature.bed")
		dp, ok := gaugePoint(m, bench)

		return ok && dp.GetAsDouble() == 60.5 && m.GetUnit() == "Cel"
	})

	// Values from the initial fleet load.
	nozzle := h.collector.lastMetric("prusa.connect.tools.nozzle_temp")
	if dp, ok := gaugePoint(nozzle, map[string]string{"prusa.tools.index": "0", "prusa.device.id": "mk4-1"}); !ok ||
		dp.GetAsDouble() != 214.8 {
		t.Errorf("nozzle_temp = %v, want 214.8 on tool 0", nozzle)
	}

	state := h.collector.lastMetric("prusa.connect.state")
	if _, ok := gaugePoint(state, map[string]string{"prusa.state": "PRINTING"}); !ok {
		t.Errorf("state = %v, want PRINTING", state)
	}

	active := h.collector.lastMetric("prusa.connect.tools.active")
	if dp, ok := gaugePoint(active, nil); !ok || dp.GetAsDouble() != 1 {
		t.Errorf("tools.active = %v, want 1", active)
	}

	if m := h.collector.lastMetric("prusa.connect.job.display"); m != nil {
		t.Errorf("string value exported as a metric: %v", m)
	}

	connected := h.collector.lastMetric("prusa.connect.device.connected")
	if dp, ok := gaugePoint(connected, bench); !ok || dp.GetAsInt() != 1 {
		t.Errorf("device.connected = %v, want 1", connected)
	}
}

func TestDisconnectDropsValues(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	// The sample predates the disconnect in the same window and must not
	// survive it.
	h.send(busapi.Window{
		Telemetry: []json.RawMessage{sample(t, "/temperature/bed", 60)},
		Events: []json.RawMessage{envelope(t, event.TypeDevicePresenceChanged, event.ClassState,
			map[string]any{"device_id": "mk4-1", "driver": "xbuddy", "connected": false})},
	})

	eventually(t, "connected = 0", func() bool {
		dp, ok := gaugePoint(h.collector.lastMetric("prusa.connect.device.connected"), bench)

		return ok && dp.GetAsInt() == 0
	})

	h.collector.mu.Lock()
	newest := h.collector.metrics[len(h.collector.metrics)-1]
	h.collector.mu.Unlock()

	for _, rm := range newest.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				if m.GetName() != "prusa.connect.device.connected" && len(m.GetGauge().GetDataPoints()) > 0 {
					t.Errorf("%s still reported after disconnect: %v", m.GetName(), m.GetGauge().GetDataPoints())
				}
			}
		}
	}

	// On reconnect, unchanged values are reloaded from the fleet.
	h.send(busapi.Window{Events: []json.RawMessage{envelope(t, event.TypeDevicePresenceChanged,
		event.ClassState, map[string]any{"device_id": "mk4-1", "driver": "xbuddy", "connected": true})}})

	eventually(t, "nozzle_temp after reconnect", func() bool {
		dp, ok := gaugePoint(h.collector.lastMetric("prusa.connect.tools.nozzle_temp"), bench)

		return ok && dp.GetAsDouble() == 214.8
	})
}

func TestFinishedPrintExportedAsSpan(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	started := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	ended := started.Add(95 * time.Minute)

	h.send(busapi.Window{Events: []json.RawMessage{envelope(t, event.TypeDeviceJobSettled, event.ClassState,
		event.JobSettled{
			JobID: "0199e3a4-9c0e-7d42-8d25-6a1f0c3b7e94", DeviceJobID: "412", DisplayName: "benchy.gcode",
			Started: started, Ended: ended, Outcome: event.JobFailed, MachineState: "STOPPED", Progress: 42,
			TimePrintingS: 5400, TimePrintingKnown: true, FilamentUsedMM: 1234.5, FilamentUsedKnown: true,
		})}})

	eventually(t, "job.settled counter", func() bool {
		m := h.collector.lastMetric("prusa.connect.job.settled")
		for _, dp := range m.GetSum().GetDataPoints() {
			want := map[string]string{"prusa.job.outcome": "failed", "prusa.device.name": "Bench MK4"}
			if hasAttrs(dp.GetAttributes(), want) {
				return dp.GetAsInt() == 1
			}
		}

		return false
	})

	// plugin.shutdown must flush the span before it returns.
	h.shutdown()

	spans := h.collector.spans()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}

	span := spans[0]
	if span.GetName() != "print_job" {
		t.Errorf("span name = %q, want print_job", span.GetName())
	}

	if start := time.Unix(0, int64(span.GetStartTimeUnixNano())).UTC(); !start.Equal(started) {
		t.Errorf("span start = %s, want %s", start, started)
	}

	if end := time.Unix(0, int64(span.GetEndTimeUnixNano())).UTC(); !end.Equal(ended) {
		t.Errorf("span end = %s, want %s", end, ended)
	}

	if span.GetStatus().GetCode() != tracepb.Status_STATUS_CODE_ERROR {
		t.Errorf("span status = %v, want error", span.GetStatus())
	}

	want := map[string]string{
		"prusa.job.display_name": "benchy.gcode", "prusa.job.outcome": "failed", "prusa.job.device_job_id": "412",
		"prusa.job.time_printing_s": "5400", "prusa.job.filament_used_mm": "1234.5", "prusa.device.model": "MK4S",
	}
	if !hasAttrs(span.GetAttributes(), want) {
		t.Errorf("span attributes = %v, want at least %v", attrMap(span.GetAttributes()), want)
	}
}

func TestPrintWithoutStartNotTimed(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	h.send(busapi.Window{Events: []json.RawMessage{envelope(t, event.TypeDeviceJobSettled, event.ClassState,
		event.JobSettled{JobID: "j-1", Ended: time.Now(), Outcome: event.JobFinished})}})

	eventually(t, "job.settled counter", func() bool {
		for _, dp := range h.collector.lastMetric("prusa.connect.job.settled").GetSum().GetDataPoints() {
			if dp.GetAsInt() == 1 {
				return true
			}
		}

		return false
	})

	// The counter and histogram are recorded together, so they arrive in the
	// same export.
	for _, dp := range h.collector.lastMetric("prusa.connect.job.duration").GetHistogram().GetDataPoints() {
		if dp.GetCount() != 0 {
			t.Errorf("print without a start time was recorded in job.duration: %v", dp)
		}
	}
}

func TestResubscribeFromLastCursor(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	h.send(busapi.Window{Cursor: "cursor-7"})
	h.feed.endSubscription()

	if again := h.subscribed(); again.Resume != "cursor-7" {
		t.Errorf("resubscribed from %q, want cursor-7", again.Resume)
	}
}

// A rejected cursor means restarting from the head, which has no resync flag,
// so the fleet must be reloaded to catch changes made in between.
func TestRejectedCursorReloadsFleet(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	h.send(busapi.Window{Cursor: "cursor-7"})

	gone := benchPrinter()
	gone.Connected = false
	h.fleet.set(gone)

	h.feed.refuseNext(busapi.ErrInvalidSubscription)
	h.feed.endSubscription()

	if rejected := h.subscribed(); rejected.Resume != "cursor-7" {
		t.Fatalf("resubscribed from %q, want cursor-7", rejected.Resume)
	}

	if fresh := h.subscribed(); fresh.Resume != "" {
		t.Fatalf("resubscribed from %q after rejection, want the head", fresh.Resume)
	}

	eventually(t, "connected = 0 from the reloaded fleet", func() bool {
		dp, ok := gaugePoint(h.collector.lastMetric("prusa.connect.device.connected"), bench)

		return ok && dp.GetAsInt() == 0
	})
}

func TestUnknownDeviceLookedUpAndRemovedOnResync(t *testing.T) {
	h := newHarness(t)
	h.mustConfigure(nil)
	h.subscribed()

	h.fleet.set(benchPrinter())
	h.send(busapi.Window{Telemetry: []json.RawMessage{sample(t, "/temperature/bed", 61)}})

	eventually(t, "device attributes from lookup", func() bool {
		_, ok := gaugePoint(h.collector.lastMetric("prusa.connect.temperature.bed"), bench)

		return ok
	})

	h.fleet.set()
	h.send(busapi.Window{Resync: true})

	eventually(t, "device removed", func() bool {
		devices, values, _ := h.module.pipeline.gauges.counts(map[string]bool{"mk4-1": true})

		return devices == 0 && values == 0
	})
}

func TestConfigureRejectsInvalidSettings(t *testing.T) {
	for name, tc := range map[string]struct {
		settings map[string]any
		mentions string
	}{
		"no endpoint":      {map[string]any{"otlp_endpoint": ""}, "otlp_endpoint"},
		"bad protocol":     {map[string]any{"otlp_protocol": "udp"}, "protocol"},
		"bad interval":     {map[string]any{"export_interval": "often"}, "export_interval"},
		"bad prefix":       {map[string]any{"metric_prefix": "9lives"}, "metric_prefix"},
		"malformed header": {map[string]any{"otlp_headers": "Bearer SECRET"}, "otlp_headers"},
		"unknown key":      {map[string]any{"otlp_timeout": "5s"}, "otlp_timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)

			err := h.configure(tc.settings)
			if err == nil {
				t.Fatal("configure succeeded")
			}

			if !strings.Contains(err.Error(), tc.mentions) {
				t.Errorf("error %q doesn't mention %s", err, tc.mentions)
			}

			if strings.Contains(err.Error(), "SECRET") {
				t.Errorf("error %q leaks a header value", err)
			}
		})
	}
}

func TestSecondConfigureRejected(t *testing.T) {
	h := newHarness(t)
	h.mustConfigure(nil)

	if err := h.configure(nil); err == nil || !strings.Contains(err.Error(), "already configured") {
		t.Fatalf("second configure returned %v, want an error", err)
	}
}

// operator is the principal test requests are made as. The test fleet lets
// it see every printer.
const operator = "user:operator"

// request calls one of the module's routes as operator.
func request(h *harness, method, path string) *httptest.ResponseRecorder {
	return requestAs(h, operator, method, path)
}

// requestAs calls one of the module's routes the way the host does: a
// routes.serve call over the session, carrying the principal the host
// authorized.
func requestAs(h *harness, principal, method, path string) *httptest.ResponseRecorder {
	h.t.Helper()

	raw, err := h.host.Call(context.Background(), routesapi.MethodServe,
		routesapi.Request{Method: method, Path: path, Principal: principal})
	if err != nil {
		h.t.Fatalf("routes.serve %s %s: %v", method, path, err)
	}

	var resp routesapi.Response
	if err = json.Unmarshal(raw, &resp); err != nil {
		h.t.Fatalf("routes.serve %s %s: read the answer: %v", method, path, err)
	}

	rec := httptest.NewRecorder()
	if err = resp.Write(rec); err != nil {
		h.t.Fatalf("routes.serve %s %s: write the answer: %v", method, path, err)
	}

	return rec
}

func decodeBody[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()

	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("response %d is not JSON: %v: %s", rec.Code, err, rec.Body)
	}

	return v
}

func TestDeviceRoute(t *testing.T) {
	h := newHarness(t, benchPrinter())

	if r := decodeBody[deviceReport](t, request(h, http.MethodGet, "/devices/mk4-1")); r.Configured {
		t.Errorf("before configure: %+v, want configured = false", r)
	}

	h.mustConfigure(nil)
	h.subscribed()

	// nozzle_temp, state and tools.active; the file name is not exported.
	eventually(t, "the printer's values", func() bool {
		r := decodeBody[deviceReport](t, request(h, http.MethodGet, "/devices/mk4-1"))

		return r.Configured && r.Exported && r.Connected && r.Values == 3
	})

	if rec := request(h, http.MethodGet, "/devices/other"); rec.Code != http.StatusNotFound {
		t.Errorf("unknown printer: status %d, want 404: %s", rec.Code, rec.Body)
	}

	h.send(busapi.Window{Events: []json.RawMessage{envelope(t, event.TypeDevicePresenceChanged, event.ClassState,
		map[string]any{"device_id": "mk4-1", "driver": "xbuddy", "connected": false})}})

	eventually(t, "the disconnected printer", func() bool {
		r := decodeBody[deviceReport](t, request(h, http.MethodGet, "/devices/mk4-1"))

		return r.Exported && !r.Connected && r.Values == 0
	})
}

// problemCode reads the code of a problem response.
func problemCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()

	if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("status %d with content type %q, want a problem response: %s", rec.Code, ct, rec.Body)
	}

	var problem struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatalf("problem response is not JSON: %v: %s", err, rec.Body)
	}

	return problem.Code
}

// GET /devices/{id} answers only about printers the caller may see. The host
// checks access to the extension, not to the printer, so the route looks the
// printer up as the caller.
func TestDeviceRouteChecksCallerAccess(t *testing.T) {
	const stranger = "user:stranger"

	h := newHarness(t, benchPrinter())
	h.fleet.limit(stranger) // sees no printers

	wantNotFound := func(what string, rec *httptest.ResponseRecorder) {
		t.Helper()

		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: status %d, want 404: %s", what, rec.Code, rec.Body)

			return
		}

		if code := problemCode(t, rec); code != deviceNotFound.Code().String() {
			t.Errorf("%s: code %q, want %q", what, code, deviceNotFound.Code())
		}

		for _, field := range []string{`"configured"`, `"exported"`, `"connected"`, `"values"`} {
			if strings.Contains(rec.Body.String(), field) {
				t.Errorf("%s: the refusal carries %s: %s", what, field, rec.Body)
			}
		}
	}

	// Checked before configure as well: being unconfigured is no reason to
	// skip the lookup.
	wantNotFound("stranger before configure", requestAs(h, stranger, http.MethodGet, "/devices/mk4-1"))

	h.mustConfigure(nil)
	h.subscribed()

	eventually(t, "the printer's values", func() bool {
		return decodeBody[deviceReport](t, request(h, http.MethodGet, "/devices/mk4-1")).Values == 3
	})

	denied := requestAs(h, stranger, http.MethodGet, "/devices/mk4-1")
	wantNotFound("stranger", denied)

	// A printer the caller may not see and one that does not exist get the
	// same answer, so ids can't be probed.
	missing := requestAs(h, stranger, http.MethodGet, "/devices/no-such-printer")
	wantNotFound("missing printer", missing)

	if strings.ReplaceAll(missing.Body.String(), "no-such-printer", "mk4-1") != denied.Body.String() {
		t.Errorf("a denied and a missing printer answer differently:\n denied:  %s\n missing: %s",
			denied.Body, missing.Body)
	}

	// Without a principal the lookup would run as the module itself, which
	// sees every printer. Refuse instead.
	wantNotFound("no principal", requestAs(h, "", http.MethodGet, "/devices/mk4-1"))

	// A principal granted the printer still gets its state.
	const owner = "user:owner"

	h.fleet.limit(owner, "mk4-1")

	r := decodeBody[deviceReport](t, requestAs(h, owner, http.MethodGet, "/devices/mk4-1"))
	if !r.Exported || r.Values != 3 {
		t.Errorf("owner: %+v, want the printer's state", r)
	}
}

// A lookup the host can't answer is a retryable 503 and shows no printer
// state.
func TestDeviceRouteLookupFailure(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	eventually(t, "the printer's values", func() bool {
		return decodeBody[deviceReport](t, request(h, http.MethodGet, "/devices/mk4-1")).Values == 3
	})

	h.fleet.failLookups(deviceapi.ErrBusy)

	rec := request(h, http.MethodGet, "/devices/mk4-1")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503: %s", rec.Code, rec.Body)
	}

	if code := problemCode(t, rec); code != deviceLookupFailed.Code().String() {
		t.Errorf("code %q, want %q", code, deviceLookupFailed.Code())
	}

	if strings.Contains(rec.Body.String(), `"values"`) {
		t.Errorf("the failure carries printer state: %s", rec.Body)
	}

	h.fleet.failLookups(nil)

	if rec = request(h, http.MethodGet, "/devices/mk4-1"); rec.Code != http.StatusOK {
		t.Errorf("after recovery: status %d, want 200: %s", rec.Code, rec.Body)
	}
}

// GET /status counts only the printers the caller may see.
func TestStatusCountsOnlyVisiblePrinters(t *testing.T) {
	const (
		stranger = "user:stranger"
		owner    = "user:owner"
	)

	second := benchPrinter()
	second.ID, second.Name = "mk4-2", "Second MK4"

	h := newHarness(t, benchPrinter(), second)
	h.fleet.limit(stranger) // sees no printers
	h.fleet.limit(owner, "mk4-1")

	h.mustConfigure(nil)
	h.subscribed()

	statusAs := func(principal string) statusReport {
		t.Helper()

		rec := requestAs(h, principal, http.MethodGet, "/status")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /status as %q: status %d: %s", principal, rec.Code, rec.Body)
		}

		return decodeBody[statusReport](t, rec)
	}

	// Each printer holds nozzle_temp, state and tools.active.
	eventually(t, "both printers' values", func() bool {
		r := statusAs(operator)

		return r.Devices == 2 && r.Values == 6
	})

	for _, tc := range []struct {
		name, principal string
		devices, values int
	}{
		{"stranger", stranger, 0, 0},
		{"owner of one printer", owner, 1, 3},
		{"no principal", "", 0, 0},
	} {
		r := statusAs(tc.principal)
		if r.Devices != tc.devices || r.Values != tc.values {
			t.Errorf("%s: devices %d values %d, want %d and %d", tc.name, r.Devices, r.Values, tc.devices, tc.values)
		}

		// Exporter health is not about any one printer.
		if !r.Configured || r.Metrics == 0 {
			t.Errorf("%s: %+v, want the exporter's health", tc.name, r)
		}
	}
}

// A printer listing the host can't answer is a retryable 503 on GET /status.
func TestStatusLookupFailure(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(nil)
	h.subscribed()

	h.fleet.failLookups(deviceapi.ErrBusy)

	rec := request(h, http.MethodGet, "/status")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503: %s", rec.Code, rec.Body)
	}

	if code := problemCode(t, rec); code != deviceLookupFailed.Code().String() {
		t.Errorf("code %q, want %q", code, deviceLookupFailed.Code())
	}

	h.fleet.failLookups(nil)

	if rec = request(h, http.MethodGet, "/status"); rec.Code != http.StatusOK {
		t.Errorf("after recovery: status %d, want 200: %s", rec.Code, rec.Body)
	}
}

func TestExportRoute(t *testing.T) {
	h := newHarness(t, benchPrinter())

	if rec := request(h, http.MethodPost, "/export"); rec.Code != http.StatusConflict {
		t.Errorf("before configure: status %d, want 409: %s", rec.Code, rec.Body)
	}

	// A long interval, so only the forced export reaches the collector.
	h.mustConfigure(map[string]any{
		"export_interval": "1h",
		"otlp_headers":    "Authorization=Bearer SECRET",
	})
	h.subscribed()

	rec := request(h, http.MethodPost, "/export")
	if r := decodeBody[exportReport](t, rec); rec.Code != http.StatusOK || !r.OK || r.Error != "" {
		t.Fatalf("POST /export = %d %+v, want ok", rec.Code, r)
	}

	if h.collector.lastMetric("prusa.connect.tools.nozzle_temp") == nil {
		t.Error("POST /export returned before the metrics reached the collector")
	}

	h.collector.mu.Lock()
	h.collector.refuse = 1_000_000
	h.collector.mu.Unlock()

	rec = request(h, http.MethodPost, "/export")
	if strings.Contains(rec.Body.String(), "SECRET") {
		t.Fatalf("POST /export leaks a header value: %s", rec.Body)
	}

	if r := decodeBody[exportReport](t, rec); rec.Code != http.StatusOK || r.OK || r.Error == "" {
		t.Errorf("POST /export against a refusing collector = %d %+v, want ok = false with an error", rec.Code, r)
	}
}

func TestStatusReportsExportFailureUntilRecovery(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.collector.mu.Lock()
	h.collector.refuse = 1_000_000
	h.collector.mu.Unlock()

	h.mustConfigure(map[string]any{"otlp_headers": "Authorization=Bearer SECRET"})
	h.subscribed()

	read := func() statusReport {
		rec := request(h, http.MethodGet, "/status")

		if strings.Contains(rec.Body.String(), "SECRET") {
			t.Fatalf("GET /status leaks a header value: %s", rec.Body)
		}

		var r statusReport
		if err := json.Unmarshal(rec.Body.Bytes(), &r); err != nil {
			t.Fatalf("GET /status: %v", err)
		}

		return r
	}

	eventually(t, "failed metric export", func() bool {
		m := read().Exports[otlpexport.SignalMetrics]

		return m.Error != "" && !m.OK && m.FailingSince != nil
	})

	h.collector.mu.Lock()
	h.collector.refuse = 0
	h.collector.mu.Unlock()

	eventually(t, "failure cleared", func() bool {
		m := read().Exports[otlpexport.SignalMetrics]

		return m.OK && m.Error == "" && m.FailingSince == nil
	})

	h.send(busapi.Window{Cursor: "c1"})

	eventually(t, "stream ok", func() bool {
		r := read()

		return r.Stream.OK && r.LastWindow != nil
	})

	if r := read(); !r.Configured || r.Devices != 1 || r.Values == 0 {
		t.Errorf("GET /status = %+v", r)
	}
}

// Creating instruments while the reader collects must not deadlock (see the
// lock order on gauges).
func TestNewMetricsDuringCollection(t *testing.T) {
	h := newHarness(t, benchPrinter())
	h.mustConfigure(map[string]any{"export_interval": "1ms"})
	h.subscribed()

	telemetry := make([]json.RawMessage, 0, 300)
	for i := range 300 {
		telemetry = append(telemetry, sample(t, fmt.Sprintf("/sensor_%d/reading", i), i))
	}

	h.send(busapi.Window{Telemetry: telemetry})

	eventually(t, "instrument cap reached", func() bool {
		_, _, metrics := h.module.pipeline.gauges.counts(nil)

		return metrics == maxInstruments
	})

	if h.module.pipeline.gauges.dropped.Load() == 0 {
		t.Error("no values counted as dropped past the cap")
	}
}

// manifestOf parses module.yaml the way the host does, so the tests check
// values rather than formatting.
func manifestOf(t *testing.T) manifest.Manifest {
	t.Helper()

	document, err := os.ReadFile("module.yaml")
	if err != nil {
		t.Fatal(err)
	}

	m, err := manifest.Parse("module.yaml", document, yaml.Unmarshal)
	if err != nil {
		t.Fatalf("the host would reject module.yaml: %v", err)
	}

	return m
}

func TestManifestDefaults(t *testing.T) {
	defaults := map[string]string{}
	for _, o := range manifestOf(t).Options {
		defaults[o.Key] = o.Default
	}

	for key, want := range map[string]string{
		"otlp_protocol":   defaultProtocol,
		"service_name":    defaultServiceName,
		"export_interval": defaultExportInterval,
		"metric_prefix":   defaultMetricPrefix,
	} {
		got, ok := defaults[key]
		if !ok {
			t.Errorf("module.yaml has no option %s", key)

			continue
		}

		if got != want {
			t.Errorf("module.yaml default for %s = %q, want %q", key, got, want)
		}
	}
}

// release-please bumps module.yaml's version only between these markers. If
// they go missing the release ships with the old version, which the host
// refuses because plugin.info reports the new one.
func TestManifestVersionHasReleasePleaseMarkers(t *testing.T) {
	document, err := os.ReadFile("module.yaml")
	if err != nil {
		t.Fatal(err)
	}

	want := "# x-release-please-start-version\nversion: " + manifestOf(t).Version + "\n# x-release-please-end\n"
	if !strings.Contains(string(document), want) {
		t.Errorf("module.yaml's version line is not wrapped in x-release-please markers:\n%s", want)
	}
}

// The host won't start the module if plugin.info and module.yaml disagree on
// the version. release-please bumps all three files.
func TestVersionsMatch(t *testing.T) {
	declared := manifestOf(t).Version

	if release.String() != declared {
		t.Errorf("main.go version %s != module.yaml version %s", release, declared)
	}

	var doc struct {
		Info struct {
			Version string `json:"version"`
		} `json:"info"`
	}

	if err := json.Unmarshal(openAPI, &doc); err != nil {
		t.Fatal(err)
	}

	if doc.Info.Version != declared {
		t.Errorf("openapi.json version %s != module.yaml version %s", doc.Info.Version, declared)
	}
}

// The extension id comes from the module path. go.mod, both builder calls and
// the fault domain must all use the same one, or the marketplace refuses the
// release or the module's error codes land under another id.
func TestWorkflowsPublishUnderExtensionModule(t *testing.T) {
	if got, want := faultDomain.String(), "com.github.aux.jamiesinn.connect-otel"; got != want {
		t.Errorf("fault domain = %s, want %s", got, want)
	}

	gomod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}

	if first, _, _ := strings.Cut(string(gomod), "\n"); first != "module "+extensionModule {
		t.Errorf("go.mod starts %q, want module %s", first, extensionModule)
	}

	for _, workflow := range []string{".github/workflows/ci.yml", ".github/workflows/release.yml"} {
		raw, readErr := os.ReadFile(workflow)
		if readErr != nil {
			t.Fatal(readErr)
		}

		found := false

		for line := range strings.Lines(string(raw)) {
			value, ok := strings.CutPrefix(strings.TrimSpace(line), "module:")
			if !ok {
				continue
			}

			found = true
			value, _, _ = strings.Cut(value, "#")

			if strings.TrimSpace(value) != extensionModule {
				t.Errorf("%s publishes as module %s, want %s", workflow, strings.TrimSpace(value), extensionModule)
			}
		}

		if !found {
			t.Errorf("%s doesn't pass module: %s to the builder", workflow, extensionModule)
		}
	}
}

// The host rejects a module whose openapi.json it can't parse.
func TestOpenAPIFragmentAccepted(t *testing.T) {
	if _, err := routesapi.ParseFragment(openAPI); err != nil {
		t.Fatal(err)
	}
}

// All settings come from module.yaml, so they show up in the UI and API.
func TestNoEnvironmentVariables(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}

	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}

		source, readErr := os.ReadFile(e.Name())
		if readErr != nil {
			t.Fatal(readErr)
		}

		if strings.Contains(string(source), "os.Getenv") || strings.Contains(string(source), "os.LookupEnv") {
			t.Errorf("%s reads an environment variable; add a setting to module.yaml instead", e.Name())
		}
	}
}
