package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// acpBackend is the provider-neutral ACP v1 runtime profile adapter. Unlike
// the product-specific ACP backends, it owns no executable name, subcommand,
// model switch, MCP injection, or provider environment: the runtime profile's
// command plus fixed_args is the complete launch contract. This keeps generic
// ACP profiles additive and prevents a future upstream provider integration
// from changing how a user-managed ACP process is invoked.
type acpBackend struct {
	cfg Config
}

const (
	acpProbeTimeout     = 10 * time.Second
	acpReaderDrainGrace = 2 * time.Second
)

type acpMessageStream struct {
	ch     chan Message
	mu     sync.Mutex
	closed bool
}

func newACPMessageStream(size int) *acpMessageStream {
	return &acpMessageStream{ch: make(chan Message, size)}
}

func (s *acpMessageStream) send(msg Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		trySend(s.ch, msg)
	}
}

func (s *acpMessageStream) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
}

// ProbeACP starts a generic ACP profile and completes a real initialize
// exchange. Registration uses this instead of accepting a successful
// executable lookup or --version output as evidence that the configured ACP
// command, fixed arguments, and its downstream service are actually usable.
func ProbeACP(ctx context.Context, executablePath string, fixedArgs []string, env map[string]string) error {
	if executablePath == "" {
		return fmt.Errorf("ACP executable path is empty")
	}
	probeCtx, cancel := context.WithTimeout(ctx, acpProbeTimeout)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, executablePath, append([]string(nil), fixedArgs...)...)
	hideAgentWindow(cmd)
	cmd.Env = buildEnv(env)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("ACP probe stdout pipe: %w", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("ACP probe stdin pipe: %w", err)
	}
	stderrBuf := newStderrTail(io.Discard, agentStderrTailBytes)
	cmd.Stderr = stderrBuf
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ACP probe: %w", err)
	}

	client := &hermesClient{
		cfg:          Config{},
		stdin:        stdin,
		pending:      make(map[int]*pendingRPC),
		pendingTools: make(map[string]*pendingToolCall),
	}
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64*1024), 10*1024*1024)
		for scanner.Scan() {
			if line := strings.TrimSpace(scanner.Text()); line != "" {
				client.handleLine(line)
			}
		}
		client.closeAllPending(fmt.Errorf("ACP probe process exited"))
	}()

	result, requestErr := client.request(probeCtx, "initialize", acpInitializeParams("multica-acp-probe", "probe"))
	_ = stdin.Close()
	if requestErr != nil {
		cancel()
		_ = cmd.Wait()
		return fmt.Errorf("ACP initialize probe failed: %s", withAgentStderr(requestErr.Error(), "ACP", stderrBuf.Tail()))
	}
	if err := validateACPInitializeResult(result); err != nil {
		cancel()
		_ = cmd.Wait()
		return err
	}

	select {
	case <-readerDone:
	case <-time.After(acpReaderDrainGrace):
		cancel()
	}
	if err := cmd.Wait(); err != nil && probeCtx.Err() == nil {
		return fmt.Errorf("ACP probe shutdown failed: %s", withAgentStderr(err.Error(), "ACP", stderrBuf.Tail()))
	}
	return nil
}

func (b *acpBackend) Execute(ctx context.Context, prompt string, opts ExecOptions) (*Session, error) {
	execPath := b.cfg.ExecutablePath
	if execPath == "" {
		return nil, fmt.Errorf("ACP runtime profile has no executable path")
	}
	if _, err := exec.LookPath(execPath); err != nil {
		return nil, fmt.Errorf("ACP executable not found at %q: %w", execPath, err)
	}

	// Generic ACP deliberately consumes ExtraArgs only. For custom runtime
	// profiles those are the profile's fixed_args. Per-agent CustomArgs and
	// all provider-specific execution knobs are intentionally ignored.
	args := append([]string(nil), opts.ExtraArgs...)
	runCtx, cancel := runContext(ctx, opts.Timeout)
	cmd := exec.CommandContext(runCtx, execPath, args...)
	hideAgentWindow(cmd)
	if opts.Cwd != "" {
		cmd.Dir = opts.Cwd
	}
	cmd.Env = buildEnv(b.cfg.Env)
	b.cfg.Logger.Info("agent command", "exec", execPath, "args", args)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("ACP stdout pipe: %w", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, fmt.Errorf("ACP stdin pipe: %w", err)
	}
	stderrBuf := newStderrTail(newLogWriter(b.cfg.Logger, "[acp:stderr] "), agentStderrTailBytes)
	cmd.Stderr = stderrBuf
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start ACP runtime: %w", err)
	}

	msgStream := newACPMessageStream(256)
	resultCh := make(chan Result, 1)
	var deliverable acpDeliverableTracker
	var streamingCurrentTurn atomic.Bool
	promptDone := make(chan hermesPromptResult, 1)
	activity := make(chan struct{}, 1)
	client := &hermesClient{
		cfg:          b.cfg,
		stdin:        stdin,
		pending:      make(map[int]*pendingRPC),
		pendingTools: make(map[string]*pendingToolCall),
		acceptNotification: func(string) bool {
			return streamingCurrentTurn.Load()
		},
		onActivity: func() {
			select {
			case activity <- struct{}{}:
			default:
			}
		},
		onMessage: func(msg Message) {
			if !streamingCurrentTurn.Load() {
				return
			}
			deliverable.observe(msg)
			msgStream.send(msg)
		},
		onPromptDone: func(result hermesPromptResult) {
			if !streamingCurrentTurn.Load() {
				return
			}
			select {
			case promptDone <- result:
			default:
			}
		},
	}

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 1024*1024), 10*1024*1024)
		for scanner.Scan() {
			if line := strings.TrimSpace(scanner.Text()); line != "" {
				client.handleLine(line)
			}
		}
		client.closeAllPending(fmt.Errorf("ACP process exited"))
	}()

	go func() {
		defer cancel()
		defer msgStream.close()
		defer close(resultCh)
		defer func() {
			_ = stdin.Close()
			_ = cmd.Wait()
		}()

		startedAt := time.Now()
		finalStatus := "completed"
		var finalError string
		var sessionID string
		var resumeRejected bool
		var effectiveModel string

		initResult, err := client.request(runCtx, "initialize", acpInitializeParams("multica-agent-sdk", b.cfg.DaemonVersion))
		if err != nil {
			finalError = withAgentStderr(fmt.Sprintf("ACP initialize failed: %v", err), "ACP", stderrBuf.Tail())
			resultCh <- Result{Status: "failed", Error: finalError, DurationMs: time.Since(startedAt).Milliseconds()}
			return
		}
		if err := validateACPInitializeResult(initResult); err != nil {
			resultCh <- Result{Status: "failed", Error: err.Error(), DurationMs: time.Since(startedAt).Milliseconds()}
			return
		}

		cwd := opts.Cwd
		if cwd == "" {
			cwd = "."
		}
		if opts.ResumeSessionID != "" {
			loadResult, loadErr := client.request(runCtx, "session/load", map[string]any{
				"cwd":        cwd,
				"sessionId":  opts.ResumeSessionID,
				"mcpServers": []any{},
			})
			if loadErr != nil {
				resumeRejected = isACPSessionNotFound(loadErr)
				if !resumeRejected {
					sessionID = opts.ResumeSessionID
				}
				resultCh <- Result{
					Status:         "failed",
					Error:          formatGenericACPError("session/load", loadErr),
					DurationMs:     time.Since(startedAt).Milliseconds(),
					SessionID:      sessionID,
					ResumeRejected: resumeRejected,
				}
				return
			}
			sessionID, _ = resolveResumedSessionID(opts.ResumeSessionID, loadResult)
			effectiveModel = extractACPCurrentModelID(loadResult)
		} else {
			newResult, newErr := client.request(runCtx, "session/new", map[string]any{
				"cwd":        cwd,
				"mcpServers": []any{},
			})
			if newErr != nil {
				resultCh <- Result{Status: "failed", Error: formatGenericACPError("session/new", newErr), DurationMs: time.Since(startedAt).Milliseconds()}
				return
			}
			sessionID = extractACPSessionID(newResult)
			if sessionID == "" {
				resultCh <- Result{Status: "failed", Error: "ACP session/new returned no session ID", DurationMs: time.Since(startedAt).Milliseconds()}
				return
			}
			effectiveModel = extractACPCurrentModelID(newResult)
		}

		client.sessionID = sessionID
		msgStream.send(Message{Type: MessageStatus, Status: "running", SessionID: sessionID})
		cancelWatchDone := make(chan struct{})
		defer close(cancelWatchDone)
		go func(id string) {
			select {
			case <-runCtx.Done():
				_ = client.notify("session/cancel", map[string]any{"sessionId": id})
			case <-cancelWatchDone:
			}
		}(sessionID)

		userText := prompt
		if opts.SystemPrompt != "" {
			userText = opts.SystemPrompt + "\n\n---\n\n" + prompt
		}
		streamingCurrentTurn.Store(true)
		_, err = client.request(runCtx, "session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt": []map[string]any{
				{"type": "text", "text": userText},
			},
		})
		if err != nil {
			switch runCtx.Err() {
			case context.DeadlineExceeded:
				finalStatus = "timeout"
				finalError = fmt.Sprintf("ACP runtime timed out after %s", opts.Timeout)
			case context.Canceled:
				finalStatus = "cancelled"
				finalError = "ACP execution cancelled"
			default:
				finalStatus = "failed"
				finalError = formatGenericACPError("session/prompt", err)
				if opts.ResumeSessionID != "" && isACPSessionNotFound(err) {
					sessionID = ""
					resumeRejected = true
				}
			}
		} else {
			select {
			case completed := <-promptDone:
				if completed.stopReason == "cancelled" {
					finalStatus = "cancelled"
					finalError = "ACP runtime cancelled the prompt"
				}
				if completed.modelID != "" {
					effectiveModel = completed.modelID
				}
				client.usageMu.Lock()
				client.usage.InputTokens += completed.usage.InputTokens
				client.usage.OutputTokens += completed.usage.OutputTokens
				client.usage.CacheReadTokens += completed.usage.CacheReadTokens
				client.usage.CacheWriteTokens += completed.usage.CacheWriteTokens
				client.usage.CostUSDTicks += completed.usage.CostUSDTicks
				client.usageMu.Unlock()
			default:
			}
			waitForACPNotificationQuiescence(runCtx, activity, readerDone, acpNotificationQuietTime, acpReaderDrainGrace)
		}

		_ = stdin.Close()
		if !waitForHermesPipeDrain(readerDone, nil, acpReaderDrainGrace) {
			cancel()
			<-readerDone
		}
		streamingCurrentTurn.Store(false)
		output, _ := deliverable.result()
		client.usageMu.Lock()
		usage := client.usage
		client.usageMu.Unlock()
		var usageMap map[string]TokenUsage
		if acpTokenUsagePresent(usage) || usage.CostUSDTicks > 0 {
			if effectiveModel == "" {
				effectiveModel = "mono-agent"
			}
			usageMap = map[string]TokenUsage{effectiveModel: usage}
		}
		resultCh <- Result{
			Status:         finalStatus,
			Output:         output,
			Error:          finalError,
			DurationMs:     time.Since(startedAt).Milliseconds(),
			SessionID:      sessionID,
			ResumeRejected: resumeRejected,
			Usage:          usageMap,
		}
	}()

	return &Session{Messages: msgStream.ch, Result: resultCh}, nil
}

func (c *hermesClient) notify(method string, params any) error {
	data, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return err
	}
	return c.writeLine(append(data, '\n'))
}

func acpInitializeParams(name, version string) map[string]any {
	if strings.TrimSpace(version) == "" {
		version = "unknown"
	}
	return map[string]any{
		"protocolVersion": 1,
		"clientInfo": map[string]any{
			"name":    name,
			"version": version,
		},
		"clientCapabilities": map[string]any{},
	}
}

func validateACPInitializeResult(raw json.RawMessage) error {
	var result struct {
		ProtocolVersion int `json:"protocolVersion"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("ACP initialize returned invalid JSON: %w", err)
	}
	if result.ProtocolVersion != 1 {
		return fmt.Errorf("ACP initialize negotiated protocol version %d, want 1", result.ProtocolVersion)
	}
	return nil
}

func formatGenericACPError(operation string, err error) string {
	var rpcErr *acpRPCError
	if !errors.As(err, &rpcErr) {
		return fmt.Sprintf("ACP %s failed: %v", operation, err)
	}
	var data struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal([]byte(rpcErr.Data), &data)
	switch data.Code {
	case "interaction_required":
		return "interaction_required: the mono-agent requested interactive input that Multica cannot provide"
	case "operator_unavailable":
		return "unable to connect to the mono-agent operator: " + rpcErr.Message
	default:
		return fmt.Sprintf("ACP %s failed: %v", operation, err)
	}
}
