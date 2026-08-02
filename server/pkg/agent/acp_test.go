package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

func TestACPHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_ACP_HELPER") != "1" {
		return
	}
	protocolVersion := 1
	if os.Getenv("ACP_HELPER_BAD_VERSION") == "1" {
		protocolVersion = 99
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var request map[string]json.RawMessage
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			continue
		}
		var method string
		_ = json.Unmarshal(request["method"], &method)
		if recordPath := os.Getenv("ACP_HELPER_RECORD"); recordPath != "" {
			file, err := os.OpenFile(recordPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err == nil {
				_, _ = fmt.Fprintln(file, method)
				_ = file.Close()
			}
		}
		id, hasID := request["id"]
		if !hasID {
			continue
		}
		result := any(map[string]any{})
		switch method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": protocolVersion,
				"agentCapabilities": map[string]any{
					"loadSession": true,
				},
			}
		case "session/new":
			result = map[string]any{"sessionId": "acp:test:00000000-0000-4000-8000-000000000001"}
		case "session/load":
			result = map[string]any{}
		case "session/prompt":
			if os.Getenv("ACP_HELPER_INTERACTION") == "1" {
				writeACPTestFrame(map[string]any{
					"jsonrpc": "2.0",
					"id":      json.RawMessage(id),
					"error": map[string]any{
						"code":    -32000,
						"message": "mono-agent requested AskUser",
						"data":    map[string]any{"code": "interaction_required"},
					},
				})
				continue
			}
			var params struct {
				SessionID string `json:"sessionId"`
				Prompt    []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(request["params"], &params)
			writeACPTestUpdate(params.SessionID, map[string]any{
				"sessionUpdate": "agent_thought_chunk",
				"content":       map[string]any{"type": "text", "text": "thinking"},
			})
			writeACPTestUpdate(params.SessionID, map[string]any{
				"sessionUpdate": "tool_call",
				"toolCallId":    "tool-1",
				"name":          "Read",
				"title":         "Read",
				"kind":          "read",
				"status":        "in_progress",
				"rawInput":      map[string]any{"path": "/tmp/example"},
			})
			writeACPTestUpdate(params.SessionID, map[string]any{
				"sessionUpdate": "tool_call_update",
				"toolCallId":    "tool-1",
				"status":        "completed",
				"rawOutput":     "ok",
			})
			promptText := ""
			if len(params.Prompt) > 0 {
				promptText = params.Prompt[0].Text
			}
			writeACPTestUpdate(params.SessionID, map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": promptText},
			})
			result = map[string]any{
				"stopReason": "end_turn",
				"usage": map[string]any{
					"totalTokens":      17,
					"inputTokens":      12,
					"outputTokens":     5,
					"cachedReadTokens": 2,
				},
			}
		}
		writeACPTestFrame(map[string]any{
			"jsonrpc": "2.0",
			"id":      json.RawMessage(id),
			"result":  result,
		})
	}
	os.Exit(0)
}

func writeACPTestUpdate(sessionID string, update map[string]any) {
	writeACPTestFrame(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": sessionID,
			"update":    update,
		},
	})
}

func writeACPTestFrame(frame map[string]any) {
	data, _ := json.Marshal(frame)
	_, _ = os.Stdout.Write(append(data, '\n'))
}

func acpHelperConfig(extra map[string]string) Config {
	env := map[string]string{"GO_WANT_ACP_HELPER": "1"}
	for key, value := range extra {
		env[key] = value
	}
	return Config{
		ExecutablePath: os.Args[0],
		Env:            env,
		Logger:         slog.Default(),
		DaemonVersion:  "test",
	}
}

func TestProbeACPPerformsInitialize(t *testing.T) {
	recordPath := t.TempDir() + "/methods"
	err := ProbeACP(context.Background(), os.Args[0], []string{"-test.run=TestACPHelperProcess"}, map[string]string{
		"GO_WANT_ACP_HELPER": "1",
		"ACP_HELPER_RECORD":  recordPath,
	})
	if err != nil {
		t.Fatalf("ProbeACP: %v", err)
	}
	recorded, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatalf("read probe record: %v", err)
	}
	if got := strings.TrimSpace(string(recorded)); got != "initialize" {
		t.Fatalf("probe methods = %q, want initialize", got)
	}
}

func TestProbeACPRejectsProtocolMismatch(t *testing.T) {
	err := ProbeACP(context.Background(), os.Args[0], []string{"-test.run=TestACPHelperProcess"}, map[string]string{
		"GO_WANT_ACP_HELPER":     "1",
		"ACP_HELPER_BAD_VERSION": "1",
	})
	if err == nil || !strings.Contains(err.Error(), "protocol version 99") {
		t.Fatalf("ProbeACP error = %v, want protocol mismatch", err)
	}
}

func TestACPBackendStreamsAndInlinesRuntimeBrief(t *testing.T) {
	backend := &acpBackend{cfg: acpHelperConfig(nil)}
	session, err := backend.Execute(context.Background(), "do the task", ExecOptions{
		Cwd:          t.TempDir(),
		SystemPrompt: "MULTICA-RUNTIME-BRIEF-CANARY",
		ExtraArgs:    []string{"-test.run=TestACPHelperProcess"},
		CustomArgs:   []string{"--must-not-reach-generic-acp"},
		Model:        "must-not-be-selected",
		Timeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	var messages []Message
	for message := range session.Messages {
		messages = append(messages, message)
	}
	result := <-session.Result
	if result.Status != "completed" {
		t.Fatalf("status = %q, error = %q", result.Status, result.Error)
	}
	wantOutput := "MULTICA-RUNTIME-BRIEF-CANARY\n\n---\n\ndo the task"
	if result.Output != wantOutput {
		t.Fatalf("output = %q, want %q", result.Output, wantOutput)
	}
	if result.SessionID == "" {
		t.Fatal("expected ACP session id")
	}
	usage := result.Usage["mono-agent"]
	if usage.InputTokens != 10 || usage.CacheReadTokens != 2 || usage.OutputTokens != 5 {
		t.Fatalf("usage = %+v", usage)
	}
	var sawThinking, sawToolUse, sawToolResult bool
	for _, message := range messages {
		sawThinking = sawThinking || message.Type == MessageThinking
		sawToolUse = sawToolUse || message.Type == MessageToolUse
		sawToolResult = sawToolResult || message.Type == MessageToolResult
	}
	if !sawThinking || !sawToolUse || !sawToolResult {
		t.Fatalf("missing streamed event(s): thinking=%v tool_use=%v tool_result=%v messages=%+v", sawThinking, sawToolUse, sawToolResult, messages)
	}
}

func TestACPBackendLoadsExistingSession(t *testing.T) {
	recordPath := t.TempDir() + "/methods"
	cfg := acpHelperConfig(map[string]string{"ACP_HELPER_RECORD": recordPath})
	backend := &acpBackend{cfg: cfg}
	prior := "acp:test:00000000-0000-4000-8000-000000000099"
	session, err := backend.Execute(context.Background(), "continue", ExecOptions{
		Cwd:             t.TempDir(),
		ExtraArgs:       []string{"-test.run=TestACPHelperProcess"},
		ResumeSessionID: prior,
		Timeout:         5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	for range session.Messages {
	}
	result := <-session.Result
	if result.Status != "completed" || result.SessionID != prior {
		t.Fatalf("result = %+v", result)
	}
	recorded, err := os.ReadFile(recordPath)
	if err != nil {
		t.Fatalf("read methods: %v", err)
	}
	methods := string(recorded)
	if !strings.Contains(methods, "session/load\n") || strings.Contains(methods, "session/resume\n") {
		t.Fatalf("methods = %q, want session/load and no session/resume", methods)
	}
}

func TestACPBackendSurfacesInteractionRequired(t *testing.T) {
	backend := &acpBackend{cfg: acpHelperConfig(map[string]string{"ACP_HELPER_INTERACTION": "1"})}
	session, err := backend.Execute(context.Background(), "ask", ExecOptions{
		Cwd:       t.TempDir(),
		ExtraArgs: []string{"-test.run=TestACPHelperProcess"},
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	for range session.Messages {
	}
	result := <-session.Result
	if result.Status != "failed" || !strings.Contains(result.Error, "interaction_required") {
		t.Fatalf("result = %+v, want explicit interaction_required failure", result)
	}
}

func TestHermesClientNotifyWritesNotificationFrame(t *testing.T) {
	var output bytes.Buffer
	client := &hermesClient{stdin: &output}
	if err := client.notify("session/cancel", map[string]any{"sessionId": "s-1"}); err != nil {
		t.Fatalf("notify: %v", err)
	}
	if got := output.String(); !strings.Contains(got, `"method":"session/cancel"`) || strings.Contains(got, `"id"`) {
		t.Fatalf("notification frame = %q", got)
	}
}
