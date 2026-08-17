// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger
	wg    sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Stats returns the durable totals for an account and refreshes the local
// cache. Reading Postgres keeps results correct after restarts and across
// multiple service instances.
func (s *Service) Stats(ctx context.Context, accountID string) (stats.AccountStats, error) {
	durable, err := s.store.AccountStats(ctx, accountID)
	if err != nil {
		return stats.AccountStats{}, err
	}
	result := stats.AccountStats{
		CallCount:        durable.CallCount,
		TotalDurationSec: durable.TotalDurationSec,
	}
	s.cache.Set(accountID, result)
	return result, nil
}

// WarmCache restores the in-memory read model from its durable Postgres copy.
func (s *Service) WarmCache(ctx context.Context) error {
	all, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	for _, st := range all {
		s.cache.Set(st.AccountID, stats.AccountStats{
			CallCount: st.CallCount, TotalDurationSec: st.TotalDurationSec,
		})
	}
	return nil
}

// RecoverRecordings retries durable work that was interrupted by a restart.
func (s *Service) RecoverRecordings(ctx context.Context) error {
	ids, err := s.store.PendingRecordingCallIDs(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		s.scheduleRecording(store.Event{CallID: id})
	}
	return nil
}

// Close waits for accepted recording work to finish or for ctx to expire.
func (s *Service) Close(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.IngestEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.scheduleRecording(rec)
	}

	return nil
}

func (s *Service) scheduleRecording(rec store.Event) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		// Request contexts are cancelled as soon as the HTTP handler returns.
		if err := s.processRecording(context.Background(), rec); err != nil {
			s.log.Error("process recording", "event_id", rec.EventID, "call_id", rec.CallID, "err", err)
		}
	}()
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
