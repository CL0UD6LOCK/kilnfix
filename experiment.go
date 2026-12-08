package main

import (
	"context"
	"os/exec"
)

func runExperiment(ctx context.Context, revision string) ([]byte, int, error) {
	cmd := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-File", `.\testdata\retry-timezone\run.ps1`, "-Revision", revision)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, -1, err
	}
	return output, 0, nil
}
