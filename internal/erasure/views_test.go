package erasure

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

type dependentViews struct {
	Views
	inputs   map[string][]string
	versions map[string]string
	order    []string
	oldChild bool
}

func (v *dependentViews) ViewDependencies(context.Context, []string) (map[string][]string, error) {
	return v.inputs, nil
}
func (v *dependentViews) ViewVersion(_ context.Context, name string) (string, error) {
	return v.versions[name], nil
}
func (v *dependentViews) Stale(context.Context, []string, time.Time) ([]string, error) {
	return nil, nil
}
func (v *dependentViews) RebuildView(_ context.Context, name string, _ time.Time) (ViewBuild, error) {
	v.order = append(v.order, name)
	v.versions[name] += "*"
	b := ViewBuild{Version: v.versions[name], Inputs: map[string]string{}}
	for _, dep := range v.inputs[name] {
		b.Inputs[dep] = v.versions[dep]
	}
	if v.oldChild && name == "public.a_child" {
		b.Inputs["public.z_parent"] = "initial"
	}
	return b, nil
}

func TestViewOrderAndConsumedVersions(t *testing.T) {
	ctx := t.Context()
	v := &dependentViews{inputs: map[string][]string{"public.a_child": {"public.z_parent"}, "public.z_parent": {"public.contacts"}}, versions: map[string]string{"public.contacts": "base", "public.z_parent": "initial"}}
	s := New(Options{Views: v})
	r := &Request{ViewsSince: time.Now(), Tables: []Table{{Name: "public.contacts"}}, Downstream: []Downstream{{Table: "public.a_child"}, {Table: "public.z_parent"}}}
	if err := s.rebuildViews(ctx, r); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(v.order, []string{"public.z_parent", "public.a_child"}) {
		t.Fatal(v.order)
	}
	// A different replica can run verification from the stored request.
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	r = &Request{}
	if err := json.Unmarshal(data, r); err != nil {
		t.Fatal(err)
	}
	if n, err := s.viewsRemaining(ctx, r); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	v.versions["public.z_parent"] = "concurrent"
	if n, err := s.viewsRemaining(ctx, r); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	v.oldChild = true
	if err := s.rebuildViews(ctx, r); err == nil {
		t.Fatal("accepted a stale input")
	}
	v.inputs["public.z_parent"] = []string{"public.a_child"}
	if err := s.rebuildViews(ctx, r); err == nil {
		t.Fatal("accepted a dependency cycle")
	}
}
