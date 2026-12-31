// Package jobs wires River job registration, insert-only and running clients,
// and job telemetry for framework hosts.
package jobs

import (
	"errors"
	"fmt"

	"github.com/riverqueue/river"
)

// Registrar is passed to an app's RegisterJobs method so the host can collect
// its workers, queues and schedules without a shared dependency bag.
type Registrar func(Definition)

// Definition is one app's River registration: worker kinds, queue concurrency
// and periodic schedules.
type Definition struct {
	Workers      []WorkerRegistration
	Queues       map[string]river.QueueConfig
	PeriodicJobs []*river.PeriodicJob
}

// WorkerRegistration adds one typed worker to a River worker bundle.
type WorkerRegistration func(*river.Workers) error

// Worker builds a WorkerRegistration for a typed River worker.
func Worker[T river.JobArgs](worker river.Worker[T]) WorkerRegistration {
	return func(workers *river.Workers) error {
		return river.AddWorkerSafely(workers, worker)
	}
}

// Registry collects every app's River registration in the host process.
type Registry struct {
	definitions []Definition
}

// NewRegistry creates an empty job registry.
func NewRegistry() *Registry {
	return &Registry{}
}

// Register adds one app's River definition to the host registry.
func (r *Registry) Register(definition Definition) {
	r.definitions = append(r.definitions, definition)
}

// Empty reports whether no app registered River work.
func (r *Registry) Empty() bool {
	if r == nil {
		return true
	}
	for _, definition := range r.definitions {
		if len(definition.Workers) > 0 || len(definition.PeriodicJobs) > 0 {
			return false
		}
	}
	return true
}

func (r *Registry) workers() (*river.Workers, error) {
	workers := river.NewWorkers()
	for _, definition := range r.definitions {
		for _, register := range definition.Workers {
			if register == nil {
				return nil, errors.New("jobs: nil worker registration")
			}
			if err := register(workers); err != nil {
				return nil, fmt.Errorf("jobs: register worker: %w", err)
			}
		}
	}
	return workers, nil
}

func (r *Registry) queues() (map[string]river.QueueConfig, error) {
	queues := make(map[string]river.QueueConfig)
	for _, definition := range r.definitions {
		for name, config := range definition.Queues {
			if name == "" {
				return nil, errors.New("jobs: queue name is required")
			}
			if config.MaxWorkers <= 0 {
				return nil, fmt.Errorf("jobs: queue %q must set a positive MaxWorkers", name)
			}
			if existing, ok := queues[name]; ok && existing != config {
				return nil, fmt.Errorf("jobs: queue %q has conflicting configurations", name)
			}
			queues[name] = config
		}
	}
	if !r.Empty() {
		if _, configured := queues[river.QueueDefault]; !configured {
			queues[river.QueueDefault] = river.QueueConfig{MaxWorkers: 1}
		}
	}
	return queues, nil
}

func (r *Registry) periodicJobs() []*river.PeriodicJob {
	var periodic []*river.PeriodicJob
	for _, definition := range r.definitions {
		periodic = append(periodic, definition.PeriodicJobs...)
	}
	return periodic
}
