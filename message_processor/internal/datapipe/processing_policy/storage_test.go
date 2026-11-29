package processing_policy

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"message_processor/internal/database"
	"message_processor/internal/types"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
)

func TestProcessingPoliciesWriteMessagesToClickHouse(t *testing.T) {
	dsn := os.Getenv("PEPEUNIT_TEST_CLICKHOUSE_URL")
	if dsn == "" {
		t.Skip("run with make test-integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	writer, err := database.NewClickHouse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	options, err := clickhouse.ParseDSN(strings.Replace(dsn, "clickhouse+native:", "clickhouse:", 1))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := clickhouse.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	const maxRecords, windowSeconds = 10, 3600
	records, window := maxRecords, windowSeconds
	now := time.Now().UTC().Truncate(time.Second)
	factory := NewBufferFactory(nil, writer, time.Hour, 1)
	policies := NewProcessingPolicy(factory)
	policies.Start(ctx)
	defer policies.Stop()

	t.Run("NRecords", func(t *testing.T) {
		id := uuid.New()
		config := types.ProcessingPolicyConfig{
			PolicyType:    types.ProcessingPolicyTypeNRecords,
			NRecordsCount: &records,
		}
		msgCtx := context.WithValue(ctx, "policy", config)
		msgCtx = context.WithValue(msgCtx, "filters", types.FiltersConfig{
			TypeInputValue: types.TypeInputValueNumber,
		})
		if err := policies.ApplyProcessingPolicy(msgCtx, id, "42", now, config); err != nil {
			t.Fatal(err)
		}
		var state, stateType string
		var created time.Time
		var maxCount, size uint32
		err := reader.QueryRow(ctx, `
			SELECT state, state_type, create_datetime, max_count, size
			FROM n_last_entry WHERE unit_io_uuid = ?`, id,
		).Scan(&state, &stateType, &created, &maxCount, &size)
		if err != nil {
			t.Fatal(err)
		}
		if state != "42" || stateType != string(types.TypeInputValueNumber) ||
			!created.Equal(now) || maxCount != maxRecords || size != 2 {
			t.Fatalf("unexpected stored message: %q %s %s max_count=%d size=%d", state, stateType, created, maxCount, size)
		}
	})

	t.Run("TimeWindow", func(t *testing.T) {
		id := uuid.New()
		config := types.ProcessingPolicyConfig{
			PolicyType:     types.ProcessingPolicyTypeTimeWindow,
			TimeWindowSize: &window,
		}
		msgCtx := context.WithValue(ctx, "policy", config)
		msgCtx = context.WithValue(msgCtx, "filters", types.FiltersConfig{
			TypeInputValue: types.TypeInputValueText,
		})
		const payload = `"green"`
		if err := policies.ApplyProcessingPolicy(msgCtx, id, payload, now, config); err != nil {
			t.Fatal(err)
		}
		var state, stateType string
		var created, expires time.Time
		var size uint32
		err := reader.QueryRow(ctx, `
			SELECT state, state_type, create_datetime, expiration_datetime, size
			FROM window_entry WHERE unit_io_uuid = ?`, id,
		).Scan(&state, &stateType, &created, &expires, &size)
		if err != nil {
			t.Fatal(err)
		}
		if state != payload || stateType != string(types.TypeInputValueText) ||
			!created.Equal(now) || !expires.Equal(now.Add(time.Hour)) || size != uint32(len(payload)) {
			t.Fatalf("unexpected stored message: %q %s %s expires=%s size=%d", state, stateType, created, expires, size)
		}
	})
}
