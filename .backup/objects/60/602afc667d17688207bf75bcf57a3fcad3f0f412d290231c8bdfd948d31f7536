// Task Scheduler - Cron-like task scheduling
package automation

import (
	"fmt"
	"log"
	"reflect"
	"runtime"
	"time"

	"github.com/robfig/cron/v3"
)

// TaskScheduler manages scheduled tasks
type TaskScheduler struct {
	cron     *cron.Cron
	tasks    map[string]*ScheduledTask
	running  bool
}

// ScheduledTask represents a scheduled task
type ScheduledTask struct {
	EntryID   cron.EntryID
	Name      string
	Func      func()
	Schedule  string
	NextRun   time.Time
	LastRun   time.Time
	RunCount  int
	Enabled   bool
}

// IntervalBuilder builds interval-based schedules
type IntervalBuilder struct {
	scheduler *TaskScheduler
	interval  time.Duration
}

// DailyBuilder builds daily schedules
type DailyBuilder struct {
	scheduler *TaskScheduler
	timeStr   string
}

// NewTaskScheduler creates a new task scheduler
func NewTaskScheduler() *TaskScheduler {
	return &TaskScheduler{
		cron:  cron.New(cron.WithSeconds()),
		tasks: make(map[string]*ScheduledTask),
	}
}

// Every creates an interval builder
func (s *TaskScheduler) Every(interval int) *IntervalBuilder {
	return &IntervalBuilder{scheduler: s, interval: time.Duration(interval) * time.Second}
}

// DailyAt creates a daily builder
func (s *TaskScheduler) DailyAt(timeStr string) *DailyBuilder {
	return &DailyBuilder{scheduler: s, timeStr: timeStr}
}

// Seconds sets the interval to seconds
func (b *IntervalBuilder) Seconds() *TaskBuilder {
	return &TaskBuilder{scheduler: b.scheduler, interval: b.interval}
}

// Minutes sets the interval to minutes
func (b *IntervalBuilder) Minutes() *TaskBuilder {
	return &TaskBuilder{scheduler: b.scheduler, interval: b.interval * time.Minute}
}

// Hours sets the interval to hours
func (b *IntervalBuilder) Hours() *TaskBuilder {
	return &TaskBuilder{scheduler: b.scheduler, interval: b.interval * time.Hour}
}

// Days sets the interval to days
func (b *IntervalBuilder) Days() *TaskBuilder {
	return &TaskBuilder{scheduler: b.scheduler, interval: b.interval * 24 * time.Hour}
}

// Do schedules the task
func (b *DailyBuilder) Do(fn func()) *ScheduledTask {
	hour, minute := parseTime(b.timeStr)
	cronExpr := fmt.Sprintf("%d %d * * *", minute, hour)
	return b.scheduler.addTask(cronExpr, fn, "daily_"+b.timeStr)
}

// TaskBuilder builds the final task
type TaskBuilder struct {
	scheduler *TaskScheduler
	interval  time.Duration
}

// Do schedules the task with interval
func (b *TaskBuilder) Do(fn func()) *ScheduledTask {
	cronExpr := b.intervalToCron(b.interval)
	name := fmt.Sprintf("interval_%v", b.interval)
	return b.scheduler.addTask(cronExpr, fn, name)
}

func (b *TaskBuilder) intervalToCron(d time.Duration) string {
	seconds := int(d.Seconds())
	if seconds < 60 {
		return fmt.Sprintf("*/%d * * * * *", seconds)
	}
	minutes := int(d.Minutes())
	if minutes < 60 {
		return fmt.Sprintf("0 */%d * * * *", minutes)
	}
	hours := int(d.Hours())
	if hours < 24 {
		return fmt.Sprintf("0 0 */%d * * *", hours)
	}
	days := hours / 24
	return fmt.Sprintf("0 0 0 */%d * *", days)
}

func (s *TaskScheduler) addTask(cronExpr string, fn func(), name string) *ScheduledTask {
	entryID, err := s.cron.AddFunc(cronExpr, func() {
		task := s.tasks[name]
		if task != nil && task.Enabled {
			task.LastRun = time.Now()
			task.RunCount++
			fn()
			entries := s.cron.Entries()
			for _, e := range entries {
				if e.ID == task.EntryID {
					task.NextRun = e.Next
					break
				}
			}
		}
	})
	if err != nil {
		log.Printf("Failed to add task %s: %v", name, err)
		return nil
	}

	task := &ScheduledTask{
		EntryID:  entryID,
		Name:     name,
		Func:     fn,
		Schedule: cronExpr,
		Enabled:  true,
	}
	s.tasks[name] = task
	log.Printf("Added task: %s (%s)", name, cronExpr)
	return task
}

// Start starts the scheduler
func (s *TaskScheduler) Start() {
	if s.running {
		log.Println("Scheduler already running")
		return
	}
	s.cron.Start()
	s.running = true
	log.Println("Task scheduler started")
}

// Stop stops the scheduler
func (s *TaskScheduler) Stop() {
	if s.running {
		s.cron.Stop()
		s.running = false
		log.Println("Task scheduler stopped")
	}
}

// GetTasks returns all tasks
func (s *TaskScheduler) GetTasks() []*ScheduledTask {
	tasks := make([]*ScheduledTask, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	return tasks
}

// EnableTask enables a task
func (s *TaskScheduler) EnableTask(name string) {
	if t, ok := s.tasks[name]; ok {
		t.Enabled = true
	}
}

// DisableTask disables a task
func (s *TaskScheduler) DisableTask(name string) {
	if t, ok := s.tasks[name]; ok {
		t.Enabled = false
	}
}

// RemoveTask removes a task
func (s *TaskScheduler) RemoveTask(name string) {
	if t, ok := s.tasks[name]; ok {
		s.cron.Remove(t.EntryID)
		delete(s.tasks, name)
	}
}

func parseTime(timeStr string) (int, int) {
	var hour, minute int
	fmt.Sscanf(timeStr, "%d:%d", &hour, &minute)
	return hour, minute
}

func getFuncName(fn func()) string {
	return runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
}