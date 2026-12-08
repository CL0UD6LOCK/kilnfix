package main

import (
	"context"
	"errors"
	"os/exec"
)

func runExperiment(ctx context.Context, revision string) ([]byte, int, error) {
	cmd := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-File", `.\testdata\retry-timezone\run.ps1`, "-Revision", revision)
	output, err := cmd.CombinedOutput()
	if err != nil {
		var exitErr *exec.ExitError
		if ctx.Err() != nil {
			return output, -1, ctx.Err()
		}
		if errors.As(err, &exitErr) {
			return output, exitErr.ExitCode(), nil
		}
		return nil, -1, err
	}
	return output, 0, nil
}
