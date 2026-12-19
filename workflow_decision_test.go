package main

import "testing"

func TestNextAction(t *testing.T) {
	tests := []struct {
		name          string
		result        Outcome
		misses, limit int
		want          Action
	}{
		{"first_miss", NotReproduced, 1, 3, RepeatExperiment},
		{"second_miss", NotReproduced, 2, 3, RepeatExperiment},
		{"at_limit", NotReproduced, 3, 3, PlanNewExperiment},
		{"past_limit", NotReproduced, 4, 3, PlanNewExperiment},
		{"one_allowed", NotReproduced, 1, 1, PlanNewExperiment},
		{"larger_budget", NotReproduced, 3, 5, RepeatExperiment},
		{"reproduced_immediately", Reproduced, 0, 3, DiagnoseBug},
		{"reproduced_after_misses", Reproduced, 2, 3, DiagnoseBug},
		{"incomplete", Inconclusive, 0, 3, HandleExperimentError},
		{"disconnect_after_misses", Inconclusive, 2, 3, HandleExperimentError},
		{"unknown", Outcome(""), 0, 3, HandleExperimentError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := nextAction(tc.result, tc.misses, tc.limit); got != tc.want {
				t.Errorf("nextAction(%q, %d, %d) = %q, want %q", tc.result, tc.misses, tc.limit, got, tc.want)
			}
		})
	}
}

func TestMissThenReproduce(t *testing.T) {
	// The second experiment reproduces the bug, so the miss count stays at one.
	const misses, limit = 1, 3
	if got := nextAction(NotReproduced, misses, limit); got != RepeatExperiment {
		t.Fatalf("first experiment: got %q, want %q", got, RepeatExperiment)
	}
	if got := nextAction(Reproduced, misses, limit); got != DiagnoseBug {
		t.Errorf("second experiment: got %q, want %q", got, DiagnoseBug)
	}
}
