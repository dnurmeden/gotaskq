// Package grpc implements the gRPC transport layer for the task queue.
package grpc

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"time"

	pb "github.com/nurmeden/gotaskq/api/gen/go"
	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/nurmeden/gotaskq/internal/usecase"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// taskLister is the storage interface for listing tasks.
type taskLister interface {
	GetTask(ctx context.Context, id string) (*domain.Task, error)
	GetResult(ctx context.Context, taskID string) (*domain.TaskResult, error)
	ListTasks(ctx context.Context, queue, taskType string, status domain.TaskStatus, cursor string, limit int) ([]*domain.Task, string, error)
}

// Server implements the TaskService gRPC server.
type Server struct {
	pb.UnimplementedTaskServiceServer
	enqueue *usecase.EnqueueUseCase
	retry   *usecase.RetryUseCase
	storage taskLister
	logger  *slog.Logger
	server  *grpc.Server
}

// ServerOption configures the gRPC Server.
type ServerOption func(*Server)

// WithServerLogger sets the structured logger.
func WithServerLogger(l *slog.Logger) ServerOption {
	return func(s *Server) { s.logger = l }
}

// WithInterceptors adds gRPC interceptors to the server.
func WithInterceptors(unary []grpc.UnaryServerInterceptor, stream []grpc.StreamServerInterceptor) ServerOption {
	return func(s *Server) {
		opts := []grpc.ServerOption{}
		for _, i := range unary {
			opts = append(opts, grpc.ChainUnaryInterceptor(i))
		}
		for _, i := range stream {
			opts = append(opts, grpc.ChainStreamInterceptor(i))
		}
		s.server = grpc.NewServer(opts...)
	}
}

// NewServer creates a new gRPC server.
func NewServer(
	enqueue *usecase.EnqueueUseCase,
	retry *usecase.RetryUseCase,
	storage taskLister,
	opts ...ServerOption,
) *Server {
	s := &Server{
		enqueue: enqueue,
		retry:   retry,
		storage: storage,
		logger:  slog.Default(),
		server:  grpc.NewServer(),
	}
	for _, opt := range opts {
		opt(s)
	}
	pb.RegisterTaskServiceServer(s.server, s)
	return s
}

// Serve starts the gRPC server on the given address.
func (s *Server) Serve(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}
	s.logger.Info("gRPC server starting", slog.String("addr", addr))
	return s.server.Serve(lis)
}

// Shutdown gracefully stops the gRPC server.
func (s *Server) Shutdown(ctx context.Context) error {
	stopped := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
		return nil
	case <-ctx.Done():
		s.server.Stop()
		return ctx.Err()
	}
}

// SubmitTask handles the SubmitTask RPC.
func (s *Server) SubmitTask(ctx context.Context, req *pb.SubmitTaskRequest) (*pb.SubmitTaskResponse, error) {
	builder := domain.NewTask(req.GetType(), nil)

	if req.GetPayload() != nil {
		payloadBytes, err := json.Marshal(req.GetPayload().AsMap())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid payload: %v", err)
		}
		builder = domain.NewTask(req.GetType(), json.RawMessage(payloadBytes))
	}

	if req.GetQueue() != "" {
		builder = builder.Queue(req.GetQueue())
	}
	if req.GetPriority() != pb.Priority_PRIORITY_UNSPECIFIED {
		builder = builder.Priority(domain.Priority(req.GetPriority()))
	}
	if req.GetMaxRetries() > 0 {
		builder = builder.MaxRetries(int(req.GetMaxRetries()))
	}
	if req.GetTimeout() != nil {
		builder = builder.Timeout(req.GetTimeout().AsDuration())
	}
	if req.GetDelay() != nil {
		builder = builder.Delay(req.GetDelay().AsDuration())
	}
	if req.GetUniqueFor() != nil {
		builder = builder.Unique(req.GetUniqueFor().AsDuration())
	}

	task, err := builder.Build()
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid task: %v", err)
	}

	if err := s.enqueue.Execute(ctx, task); err != nil {
		return nil, mapDomainError(err)
	}

	return &pb.SubmitTaskResponse{
		Task: taskToProto(task),
	}, nil
}

// GetTask handles the GetTask RPC.
func (s *Server) GetTask(ctx context.Context, req *pb.GetTaskRequest) (*pb.GetTaskResponse, error) {
	task, err := s.storage.GetTask(ctx, req.GetTaskId())
	if err != nil {
		return nil, mapDomainError(err)
	}

	return &pb.GetTaskResponse{
		Task: taskToProto(task),
	}, nil
}

// GetTaskResult handles the GetTaskResult RPC.
func (s *Server) GetTaskResult(ctx context.Context, req *pb.GetTaskResultRequest) (*pb.GetTaskResultResponse, error) {
	result, err := s.storage.GetResult(ctx, req.GetTaskId())
	if err != nil {
		return nil, mapDomainError(err)
	}

	return &pb.GetTaskResultResponse{
		Result: resultToProto(result),
	}, nil
}

// ListTasks handles the ListTasks RPC.
func (s *Server) ListTasks(ctx context.Context, req *pb.ListTasksRequest) (*pb.ListTasksResponse, error) {
	pageSize := int(req.GetPageSize())
	if pageSize <= 0 {
		pageSize = 50
	}

	var statusFilter domain.TaskStatus
	if req.GetStatus() != pb.TaskStatus_TASK_STATUS_UNSPECIFIED {
		statusFilter = protoToTaskStatus(req.GetStatus())
	}

	tasks, nextCursor, err := s.storage.ListTasks(ctx,
		req.GetQueue(), req.GetTaskType(), statusFilter,
		req.GetCursor(), pageSize,
	)
	if err != nil {
		return nil, mapDomainError(err)
	}

	protoTasks := make([]*pb.Task, len(tasks))
	for i, t := range tasks {
		protoTasks[i] = taskToProto(t)
	}

	return &pb.ListTasksResponse{
		Tasks:      protoTasks,
		NextCursor: nextCursor,
	}, nil
}

// CancelTask handles the CancelTask RPC.
func (s *Server) CancelTask(_ context.Context, _ *pb.CancelTaskRequest) (*pb.CancelTaskResponse, error) {
	return nil, status.Error(codes.Unimplemented, "cancel not yet implemented")
}

// RetryTask handles the RetryTask RPC.
func (s *Server) RetryTask(ctx context.Context, req *pb.RetryTaskRequest) (*pb.RetryTaskResponse, error) {
	task, err := s.retry.Retry(ctx, req.GetTaskId())
	if err != nil {
		return nil, mapDomainError(err)
	}

	return &pb.RetryTaskResponse{
		Task: taskToProto(task),
	}, nil
}

// taskToProto converts a domain Task to its protobuf representation.
func taskToProto(t *domain.Task) *pb.Task {
	task := &pb.Task{
		Id:         t.ID,
		Type:       t.Type,
		Queue:      t.Queue,
		Priority:   pb.Priority(t.Priority),
		Status:     taskStatusToProto(t.Status),
		MaxRetries: int32(t.MaxRetries),
		RetryCount: int32(t.RetryCount),
		LastError:  t.LastError,
		CreatedAt:  timestamppb.New(t.CreatedAt),
		UpdatedAt:  timestamppb.New(t.UpdatedAt),
	}

	if len(t.Payload) > 0 {
		var m map[string]any
		if json.Unmarshal(t.Payload, &m) == nil {
			task.Payload, _ = structpb.NewStruct(m)
		}
	}
	if t.Timeout > 0 {
		task.Timeout = durationpb.New(t.Timeout)
	}
	if t.Delay > 0 {
		task.Delay = durationpb.New(t.Delay)
	}
	if t.UniqueFor > 0 {
		task.UniqueFor = durationpb.New(t.UniqueFor)
	}
	if !t.ScheduledAt.IsZero() {
		task.ScheduledAt = timestamppb.New(t.ScheduledAt)
	}
	if !t.CompletedAt.IsZero() {
		task.CompletedAt = timestamppb.New(t.CompletedAt)
	}

	return task
}

// resultToProto converts a domain TaskResult to its protobuf representation.
func resultToProto(r *domain.TaskResult) *pb.TaskResult {
	result := &pb.TaskResult{
		TaskId:    r.TaskID,
		Status:    taskStatusToProto(r.Status),
		Error:     r.Error,
		Duration:  durationpb.New(r.Duration),
		CreatedAt: timestamppb.New(r.CreatedAt),
	}

	if len(r.Output) > 0 {
		var m map[string]any
		if json.Unmarshal(r.Output, &m) == nil {
			result.Output, _ = structpb.NewStruct(m)
		}
	}

	return result
}

// taskStatusToProto maps domain TaskStatus to protobuf TaskStatus.
func taskStatusToProto(s domain.TaskStatus) pb.TaskStatus {
	switch s {
	case domain.TaskStatusPending:
		return pb.TaskStatus_TASK_STATUS_PENDING
	case domain.TaskStatusActive:
		return pb.TaskStatus_TASK_STATUS_ACTIVE
	case domain.TaskStatusCompleted:
		return pb.TaskStatus_TASK_STATUS_COMPLETED
	case domain.TaskStatusFailed:
		return pb.TaskStatus_TASK_STATUS_FAILED
	case domain.TaskStatusRetrying:
		return pb.TaskStatus_TASK_STATUS_RETRYING
	case domain.TaskStatusDead:
		return pb.TaskStatus_TASK_STATUS_DEAD
	case domain.TaskStatusScheduled:
		return pb.TaskStatus_TASK_STATUS_SCHEDULED
	default:
		return pb.TaskStatus_TASK_STATUS_UNSPECIFIED
	}
}

// protoToTaskStatus maps protobuf TaskStatus to domain TaskStatus.
func protoToTaskStatus(s pb.TaskStatus) domain.TaskStatus {
	switch s {
	case pb.TaskStatus_TASK_STATUS_PENDING:
		return domain.TaskStatusPending
	case pb.TaskStatus_TASK_STATUS_ACTIVE:
		return domain.TaskStatusActive
	case pb.TaskStatus_TASK_STATUS_COMPLETED:
		return domain.TaskStatusCompleted
	case pb.TaskStatus_TASK_STATUS_FAILED:
		return domain.TaskStatusFailed
	case pb.TaskStatus_TASK_STATUS_RETRYING:
		return domain.TaskStatusRetrying
	case pb.TaskStatus_TASK_STATUS_DEAD:
		return domain.TaskStatusDead
	case pb.TaskStatus_TASK_STATUS_SCHEDULED:
		return domain.TaskStatusScheduled
	default:
		return ""
	}
}

// mapDomainError converts domain errors to gRPC status errors.
func mapDomainError(err error) error {
	switch {
	case err == nil:
		return nil
	case isErr(err, domain.ErrTaskNotFound):
		return status.Error(codes.NotFound, err.Error())
	case isErr(err, domain.ErrDuplicateTask):
		return status.Error(codes.AlreadyExists, err.Error())
	case isErr(err, domain.ErrQueueFull):
		return status.Error(codes.ResourceExhausted, err.Error())
	case isErr(err, domain.ErrHandlerNotFound):
		return status.Error(codes.NotFound, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func isErr(err, target error) bool {
	for err != nil {
		if err == target {
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// ensure compile-time interface compliance
var _ time.Duration // prevent unused import warning — used in conversions