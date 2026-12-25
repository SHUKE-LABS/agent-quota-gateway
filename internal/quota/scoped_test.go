package quota

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func scopedResponse(kv ...string) *http.Response {
	h := http.Header{}
	for i := 0; i < len(kv); i += 2 {
		h.Set("anthropic-ratelimit-unified-"+kv[i], kv[i+1])
	}
	return &http.Response{Header: h}
}

func TestExtract_scopedWindows(t *testing.T) {
	s := Extract(scopedResponse(
		"7d_oi-status", "rejected", "7d_oi-utilization", "1.0", "7d_oi-reset", "1794150000",
		"7d_oi-surpassed-threshold", "1.0",
		"5h_x-status", "allowed",
		"7d_bad-reset", "soon",
		"7d_-status", "rejected",
		"7d-status", "allowed", "overage-status", "rejected", "status", "rejected",
	))
	one, reset := 1.0, time.Unix(1794150000, 0).UTC()
	want := map[string]ScopedWindow{
		"7d_oi": {Status: "rejected", Utilization: &one, Reset: &reset},
		"5h_x":  {Status: "allowed"},
	}
	if !reflect.DeepEqual(s.UnifiedScoped, want) {
		t.Errorf("scoped windows = %+v, want %+v", s.UnifiedScoped, want)
	}
	if s := Extract(scopedResponse("7d-status", "allowed")); s.UnifiedScoped != nil {
		t.Errorf("scoped windows without a scoped header = %+v, want nil", s.UnifiedScoped)
	}
}

func TestIsScopedClaim(t *testing.T) {
	for claim, want := range map[string]bool{
		"seven_day_opus": true, "seven_day_overage_included": true, "five_hour_opus": true,
		"seven_day": false, "five_hour": false, "overage": false, "": false, "seven_day_": false, "monthly_opus": false,
	} {
		if got := IsScopedClaim(claim); got != want {
			t.Errorf("IsScopedClaim(%q) = %v, want %v", claim, got, want)
		}
	}
}

func TestMerge_scopedWindowsAndParks(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	unix := func(d time.Duration) string { return strconv.FormatInt(now.Add(d).Unix(), 10) }
	at := func(d time.Duration, kv ...string) Snapshot {
		s := Extract(scopedResponse(kv...))
		s.AsOf = now.Add(d)
		return s
	}
	st := NewStore()
	st.Merge("a", at(0,
		"7d_oi-status", "rejected", "7d_oi-utilization", "1.0", "7d_oi-reset", unix(2*time.Hour),
		"7d_xx-status", "rejected", "7d_xx-reset", unix(time.Hour),
		"5h_noreset-status", "allowed"))
	st.ParkModel("a", "fable", now.Add(2*time.Hour))
	st.ParkModel("a", "opus", now.Add(time.Hour))
	first := st.Get("a")

	// A partial report keeps the fields it leaves out; a window that never
	// named a reset goes as soon as it is no longer reported.
	st.Merge("a", at(time.Minute, "7d_oi-utilization", "0.5"))
	got := st.Get("a")
	if w := got.UnifiedScoped["7d_oi"]; w.Status != "rejected" || w.Utilization == nil || *w.Utilization != 0.5 || w.Reset == nil {
		t.Errorf("partial merge = %+v", w)
	}
	if _, ok := got.UnifiedScoped["5h_noreset"]; ok || len(got.UnifiedScoped) != 2 {
		t.Errorf("scoped windows after a partial merge = %+v", got.UnifiedScoped)
	}
	if len(first.UnifiedScoped) != 3 || *first.UnifiedScoped["7d_oi"].Utilization != 1 {
		t.Errorf("Merge changed a snapshot already handed out: %+v", first.UnifiedScoped)
	}

	// Elapsed entries go on the next merge.
	st.Merge("a", at(time.Hour, "7d-status", "allowed"))
	got = st.Get("a")
	if len(got.UnifiedScoped) != 1 || len(got.ModelParks) != 1 || got.ModelParks["fable"].IsZero() {
		t.Errorf("after the first reset: windows %+v parks %+v", got.UnifiedScoped, got.ModelParks)
	}
	// A response that repeats an elapsed window removes the earlier entry.
	st.Merge("a", at(90*time.Minute, "7d_oi-status", "rejected", "7d_oi-reset", unix(80*time.Minute)))
	if got = st.Get("a"); got.UnifiedScoped != nil {
		t.Errorf("elapsed window kept: %+v", got.UnifiedScoped)
	}
}

func TestStore_modelParks(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	st := NewStore()
	changes := 0
	st.SetOnChange(func() { changes++ })

	st.ParkModel("a", "fable", now.Add(2*time.Hour))
	got := st.Get("a")
	if !got.HasData() || got.Backend != "a" || !got.AsOf.IsZero() {
		t.Errorf("park-only snapshot = %+v, want data, no AsOf", got)
	}
	st.ParkModel("a", "fable", now.Add(time.Hour))
	if until := st.Get("a").ModelParks["fable"]; !until.Equal(now.Add(2 * time.Hour)) {
		t.Errorf("a shorter park replaced a longer one: %v", until)
	}
	st.ClearModelPark("a", "opus")
	st.ClearModelPark("b", "opus")
	st.ClearModelParks("b")
	if changes != 1 {
		t.Errorf("onChange ran %d times, want once for the one real change", changes)
	}
	if _, ok := st.Snapshot()["b"]; ok {
		t.Error("clearing an unknown key created an entry")
	}

	// The claim-named window lives only as long as a park does.
	reset := now.Add(2 * time.Hour)
	st.Merge("a", Snapshot{AsOf: now, UnifiedScoped: map[string]ScopedWindow{
		"seven_day_opus": {Status: "rejected", Reset: &reset}, "7d_oi": {Status: "rejected", Reset: &reset}}})
	st.ParkModel("a", "opus", reset)

	raw, err := json.Marshal(st.Get("a"))
	if err != nil {
		t.Fatal(err)
	}
	var back Snapshot
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, st.Get("a")) {
		t.Errorf("JSON round trip = %+v, want %+v", back, st.Get("a"))
	}

	st.ClearModelPark("a", "fable")
	if n := len(st.Get("a").UnifiedScoped); n != 2 {
		t.Errorf("%d scoped windows with a park left, want 2", n)
	}
	if len(got.ModelParks) != 1 {
		t.Errorf("clearing changed a snapshot already handed out: %+v", got.ModelParks)
	}
	st.ClearModelPark("a", "opus")
	got = st.Get("a")
	if _, ok := got.UnifiedScoped["7d_oi"]; got.ModelParks != nil || len(got.UnifiedScoped) != 1 || !ok {
		t.Errorf("after the last park: %+v / %+v", got.ModelParks, got.UnifiedScoped)
	}
}
