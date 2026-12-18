// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/structpb"
)

const forkUsage = `Usage:
  ax fork task <source-task> --name <new-task> [flags] [-- <command...>]

Create a new suspended Task from a pinned snapshot of a SUSPENDED source task.

The forked task inherits the source task's filesystem snapshot, compute profile,
workspace path, gateway, env, config, debug, session_id, and goal unless
overridden. At least one of --goal or -- <command...> must be supplied.

Flags:
  --name string        Name of the new forked task (required)
  --gateway string     Gateway name (defaults to the source task's gateway)
  --no-gateway         Clear the inherited gateway (no external network access)
  --config string      Runner config JSON object, or @file to read from a file
  --goal string        Goal text, or @file to read from a file`

type forkFlags struct {
	sourceTask string
	name       string
	gateway    string
	noGateway  bool
	config     string
	goal       string
	commands   []string
	help       bool
}

// parseForkArgs parses the arguments of `ax fork`: `task <source-task>` (or
// `<source-task>`), flags in any order, and optional `-- <command...>`.
func parseForkArgs(args []string) (forkFlags, error) {
	before := args
	var commands []string
	if idx := slices.Index(args, "--"); idx >= 0 {
		before = args[:idx]
		commands = slices.Clone(args[idx+1:])
	}

	fs := flag.NewFlagSet("ax fork", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out forkFlags
	fs.StringVar(&out.name, "name", "", "name of the new forked task")
	fs.StringVar(&out.gateway, "gateway", "", "gateway name")
	fs.BoolVar(&out.noGateway, "no-gateway", false, "disable gateway (no external network access)")
	fs.StringVar(&out.config, "config", "", "runner config JSON object or @file")
	fs.StringVar(&out.goal, "goal", "", "goal text or @file")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var names []string
	for rest := before; ; {
		if err := fs.Parse(rest); err != nil {
			return forkFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		names = append(names, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	if len(names) == 2 && names[0] == "task" {
		names = names[1:]
	}
	if len(names) != 1 {
		return forkFlags{}, fmt.Errorf("expected: ax fork task <source-task>")
	}
	out.sourceTask = names[0]
	out.commands = commands

	if out.name == "" {
		return forkFlags{}, errors.New("missing required flag: --name <new-task>")
	}
	if out.gateway != "" && out.noGateway {
		return forkFlags{}, errors.New("--gateway and --no-gateway are mutually exclusive")
	}
	if len(out.commands) == 0 && out.goal == "" {
		return forkFlags{}, errors.New("at least one of --goal or -- <command...> is required")
	}
	return out, nil
}

func readValueOrFile(val string) (string, error) {
	if path, ok := strings.CutPrefix(val, "@"); ok {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("reading %q: %w", path, err)
		}
		return string(data), nil
	}
	return val, nil
}

func buildForkRequest(atespace string, flags forkFlags) (*v1alpha1.ForkTaskRequest, error) {
	overrides := &v1alpha1.ForkOverrides{
		Commands:  slices.Clone(flags.commands),
		NoGateway: flags.noGateway,
	}
	if flags.gateway != "" {
		overrides.Gateway = &v1alpha1.GatewayRef{Name: flags.gateway}
	}
	if flags.config != "" {
		raw, err := readValueOrFile(flags.config)
		if err != nil {
			return nil, fmt.Errorf("reading --config: %w", err)
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err != nil {
			return nil, fmt.Errorf("parsing --config as JSON object: %w", err)
		}
		if obj == nil {
			return nil, errors.New("invalid --config: expected a JSON object")
		}
		st, err := structpb.NewStruct(obj)
		if err != nil {
			return nil, fmt.Errorf("encoding --config: %w", err)
		}
		overrides.Config = st
	}
	if flags.goal != "" {
		text, err := readValueOrFile(flags.goal)
		if err != nil {
			return nil, fmt.Errorf("reading --goal: %w", err)
		}
		overrides.Goal = &v1alpha1.Goal{Text: text}
	}
	return &v1alpha1.ForkTaskRequest{
		Atespace:   atespace,
		SourceTask: flags.sourceTask,
		Name:       flags.name,
		Overrides:  overrides,
	}, nil
}

func runFork(serverURL, atespace string, args []string) error {
	flags, err := parseForkArgs(args)
	if err != nil {
		return err
	}
	req, err := buildForkRequest(atespace, flags)
	if err != nil {
		return err
	}

	c, conn, err := getAXClient(serverURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleRPCTimeout)
	defer cancel()

	task, err := c.ForkTask(ctx, req)
	if err != nil {
		return err
	}
	fmt.Printf("task.ax.io/%s created\n", task.GetMetadata().GetName())
	return nil
}
