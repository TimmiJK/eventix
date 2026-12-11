package auth

import (
	"context"
	"database/sql"
	"errors"
	pb "eventix/proto/auth/pb"
	"eventix/services/auth/internal/authctx"
	"eventix/services/auth/internal/repository"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (am *AuthManager) SubmitOrganizerRequest(ctx context.Context, req *pb.SubmitOrganizerRequestRequest) (*pb.SubmitOrganizerRequestResponse, error) {
	userID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	reason := strings.TrimSpace(req.GetReason())
	if reason == "" || utf8.RuneCountInString(reason) > 500 {
		return nil, status.Error(codes.InvalidArgument, "reason must have 1–500 characters")
	}

	id, err := am.repo.CreateOrganizerRequest(ctx, userID, reason)
	if err != nil {
		return nil, am.organizerRequestError(ctx, err)
	}

	return &pb.SubmitOrganizerRequestResponse{RequestId: id.String()}, nil
}

func (am *AuthManager) ListOrganizerRequests(ctx context.Context, _ *pb.ListOrganizerRequestsRequest) (*pb.ListOrganizerRequestsResponse, error) {
	adminID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	requests, err := am.repo.ListPendingOrganizerRequests(ctx, adminID)
	if err != nil {
		return nil, am.organizerRequestError(ctx, err)
	}

	result := make([]*pb.OrganizerRoleRequest, 0, len(requests))
	for _, request := range requests {
		result = append(result, &pb.OrganizerRoleRequest{
			Id:     request.ID.String(),
			UserId: request.UserID.String(),
			Reason: request.Reason,
		})
	}

	return &pb.ListOrganizerRequestsResponse{Requests: result}, nil
}

func (am *AuthManager) ReviewOrganizerRequest(ctx context.Context, req *pb.ReviewOrganizerRequestRequest) (*pb.ReviewOrganizerRequestResponse, error) {
	adminID, ok := authctx.UserID(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "authentication required")
	}

	requestID, err := uuid.Parse(req.GetRequestId())
	if err != nil || requestID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "invalid request id")
	}

	if err := am.repo.ReviewOrganizerRequest(ctx, adminID, requestID, req.GetApprove()); err != nil {
		return nil, am.organizerRequestError(ctx, err)
	}

	return &pb.ReviewOrganizerRequestResponse{Success: true}, nil
}

func (am *AuthManager) organizerRequestError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, repository.ErrOrganizerAdminRequired):
		return status.Error(codes.PermissionDenied, "administrator role required")
	case errors.Is(err, repository.ErrOrganizerRequestUnavailable):
		return status.Error(codes.FailedPrecondition, "organizer request is unavailable")
	case errors.Is(err, repository.ErrOrganizerRequestReviewed):
		return status.Error(codes.Aborted, "organizer request already reviewed")
	case errors.Is(err, sql.ErrNoRows):
		return status.Error(codes.NotFound, "organizer request not found")
	default:
		am.logger.ErrorContext(ctx, "Organizer request failed", "error", err)
		return status.Error(codes.Internal, "organizer request failed")
	}
}
