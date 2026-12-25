// SPDX-License-Identifier: Apache-2.0
package lambda

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/skyoo2003/devcloud/internal/shared/workload"
)

// runtimeImages maps the runtimes DevCloud runs to their AWS base image. The
// lists below come from
// https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtimes.html and
// https://docs.aws.amazon.com/lambda/latest/dg/runtime-support-policy.html.
var runtimeImages = map[string]string{
	"python3.8":  "python:3.8",
	"python3.9":  "python:3.9",
	"python3.10": "python:3.10",
	"python3.11": "python:3.11",
	"python3.12": "python:3.12",
	"python3.13": "python:3.13",
	"python3.14": "python:3.14",
	"python3.15": "python:3.15",
	"nodejs18.x": "nodejs:18",
	"nodejs20.x": "nodejs:20",
	"nodejs22.x": "nodejs:22",
	"nodejs24.x": "nodejs:24",
	"nodejs26.x": "nodejs:26",
}

// manageOnlyRuntimes can be created on AWS but not run by DevCloud.
var manageOnlyRuntimes = []string{
	"nodejs16.x",
	"java8.al2", "java11", "java17", "java21", "java25",
	"java8.al2023", "java11.al2023", "java17.al2023",
	"dotnet6", "dotnet8", "dotnet10",
	"ruby3.2", "ruby3.3", "ruby3.4", "ruby4.0",
	"provided.al2", "provided.al2023",
	"custom",
}

// updateOnlyRuntimes are closed to new functions on AWS, but functions that
// already use them can still be updated.
var updateOnlyRuntimes = []string{"java8", "go1.x", "provided", "ruby2.7", "nodejs14.x", "python3.7"}

// runtimeRejection returns why AWS refuses the runtime, or "". An empty name
// passes: it is absent for container images, and on an update that keeps the
// runtime.
func runtimeRejection(runtime string, update bool) string {
	if _, ok := runtimeImages[runtime]; ok || runtime == "" || slices.Contains(manageOnlyRuntimes, runtime) ||
		(update && slices.Contains(updateOnlyRuntimes, runtime)) {
		return ""
	}
	if slices.Contains(updateOnlyRuntimes, runtime) {
		return fmt.Sprintf("The runtime parameter of %s is no longer supported for creating AWS Lambda functions", runtime)
	}
	allowed := slices.Concat(slices.Sorted(maps.Keys(runtimeImages)), manageOnlyRuntimes)
	return fmt.Sprintf("Value %s at 'runtime' failed to satisfy constraint: Member must satisfy enum value set: [%s]", runtime, strings.Join(allowed, ", "))
}

func runtimeImage(runtime string) (string, error) {
	image, ok := runtimeImages[runtime]
	if !ok {
		return "", fmt.Errorf("%w: DevCloud cannot run %q functions", ErrUnsupportedRuntime, runtime)
	}
	return "public.ecr.aws/lambda/" + image, nil
}
func runDocker(ctx context.Context, input []byte, args ...string) ([]byte, error) {
	return workload.DefaultContainerRunner()(ctx, input, args...)
}
