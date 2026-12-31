package core

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/flyteorg/flyte/v2/gen/go/flyteidl2/task"
	"github.com/flyteorg/flyte/v2/runs/repository/models"
)

func newRateTrigger(t *testing.T, rate *task.FixedRate, updatedAt time.Time) *models.Trigger {
	t.Helper()
	spec, err := proto.Marshal(&task.TriggerAutomationSpec{
		Type: task.TriggerAutomationSpecType_TYPE_SCHEDULE,
		Automation: &task.TriggerAutomationSpec_Schedule{
			Schedule: &task.Schedule{Expression: &task.Schedule_Rate{Rate: rate}},
		},
	})
	require.NoError(t, err)
	return &models.Trigger{AutomationSpec: spec, UpdatedAt: updatedAt}
}

// A fixed rate whose duration does not fit in time.Duration used to wrap to a
// negative delay, making StartTime loop forever and hang the scheduler.
func TestFixedRateOverflowIsRejected(t *testing.T) {
	trigger := newRateTrigger(t, &task.FixedRate{
		Value:     200000,
		Unit:      task.FixedRateUnit_FIXED_RATE_UNIT_DAY,
		StartTime: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
	}, time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))

	_, err := ParseSchedule(trigger)
	require.Error(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := StartTime(trigger)
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("StartTime did not return for an overflowing fixed rate")
	}
}

func TestFixedRateStartTimeAdvancesPastLastExecution(t *testing.T) {
	trigger := newRateTrigger(t, &task.FixedRate{
		Value:     1,
		Unit:      task.FixedRateUnit_FIXED_RATE_UNIT_DAY,
		StartTime: timestamppb.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
	}, time.Date(2026, 1, 3, 12, 0, 0, 0, time.UTC))

	st, err := StartTime(trigger)
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC), st)
}

// Deploying a trigger again replaces its schedule but keeps TriggeredAt, and keeps UpdatedAt
// unless the active state changes, so catchup must not apply the new schedule to the time
// before the deploy.
func TestCatchUpSkipsTimesBeforeDeploy(t *testing.T) {
	at := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, time.UTC) }
	daily := newCronTrigger(t, "daily", "0 3 * * *", "", time.Time{}).AutomationSpec
	every12h := newRateTrigger(t, &task.FixedRate{
		Value: 12,
		Unit:  task.FixedRateUnit_FIXED_RATE_UNIT_HOUR,
	}, time.Time{}).AutomationSpec
	every12hFromStart := newRateTrigger(t, &task.FixedRate{
		Value:     12,
		Unit:      task.FixedRateUnit_FIXED_RATE_UNIT_HOUR,
		StartTime: timestamppb.New(at(1, 6)),
	}, time.Time{}).AutomationSpec

	tests := []struct {
		name        string
		spec        []byte
		deployedAt  time.Time
		updatedAt   time.Time
		triggeredAt time.Time // zero means never fired
		to          time.Time
		want        []time.Time
	}{
		{
			name:        "cron deployed after last run",
			spec:        daily,
			deployedAt:  at(20, 15),
			updatedAt:   at(1, 0),
			triggeredAt: at(1, 0),
			to:          at(20, 18),
		},
		{
			name:       "cron deployed again before first run",
			spec:       daily,
			deployedAt: at(20, 15),
			updatedAt:  at(1, 0),
			to:         at(20, 18),
		},
		{
			name:       "cron missed after deploy",
			spec:       daily,
			deployedAt: at(20, 15),
			updatedAt:  at(1, 0),
			to:         at(22, 4),
			want:       []time.Time{at(21, 3), at(22, 3)},
		},
		{
			name:        "cron missed after last run",
			spec:        daily,
			deployedAt:  at(1, 0),
			updatedAt:   at(1, 0),
			triggeredAt: at(20, 3),
			to:          at(22, 4),
			want:        []time.Time{at(21, 3), at(22, 3)},
		},
		{
			name:        "activated again after deploy",
			spec:        daily,
			deployedAt:  at(1, 0),
			updatedAt:   at(21, 15),
			triggeredAt: at(10, 3),
			to:          at(22, 4),
			want:        []time.Time{at(22, 3)},
		},
		{
			name:       "time equal to deploy is skipped",
			spec:       daily,
			deployedAt: at(20, 3),
			updatedAt:  at(1, 0),
			to:         at(21, 4),
			want:       []time.Time{at(21, 3)},
		},
		{
			name:      "no deploy time",
			spec:      daily,
			updatedAt: at(20, 0),
			to:        at(21, 4),
			want:      []time.Time{at(20, 3), at(21, 3)},
		},
		{
			// Runs stay 12h apart from the last run at 01:00, not from the deploy.
			name:        "fixed rate keeps its phase",
			spec:        every12h,
			deployedAt:  at(20, 15),
			updatedAt:   at(1, 0),
			triggeredAt: at(19, 1),
			to:          at(21, 14),
			want:        []time.Time{at(21, 1), at(21, 13)},
		},
		{
			name:        "fixed rate with start time",
			spec:        every12hFromStart,
			deployedAt:  at(20, 15),
			updatedAt:   at(1, 0),
			triggeredAt: at(19, 6),
			to:          at(21, 7),
			want:        []time.Time{at(20, 18), at(21, 6)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trigger := &models.Trigger{
				AutomationSpec: tt.spec,
				DeployedAt:     tt.deployedAt,
				UpdatedAt:      tt.updatedAt,
				TriggeredAt:    sql.NullTime{Time: tt.triggeredAt, Valid: !tt.triggeredAt.IsZero()},
			}

			got, err := GetCatchUpTimes(trigger, tt.to)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)

			exec := &recordingExecutor{}
			NewGoCronScheduler(exec).CatchupAll(context.Background(), []*models.Trigger{trigger}, tt.to, 100)
			require.Equal(t, len(tt.want), exec.count())
		})
	}
}
