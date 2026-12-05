package graph

import (
	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func MapGRPCToGraphQLError(err error) *gqlerror.Error {
	if err == nil {
		return nil
	}

	code, message := "INTERNAL", "Internal server error"

	switch status.Code(err) {
	case codes.NotFound:
		code, message = "NOT_FOUND", "Resource not found"
	case codes.AlreadyExists, codes.Aborted:
		code, message = "CONFLICT", "The operation conflicts with current state"
	case codes.InvalidArgument:
		code, message = "BAD_REQUEST", "Invalid request"
	case codes.Unauthenticated:
		code, message = "UNAUTHORIZED", "Authentication required or invalid credentials"
	case codes.PermissionDenied:
		code, message = "FORBIDDEN", "Access denied"
	case codes.FailedPrecondition:
		code, message = "FAILED_PRECONDITION", "The operation cannot be completed in the current state"
	case codes.ResourceExhausted:
		code, message = "RESOURCE_EXHAUSTED", "Limit reached"
	case codes.Unavailable:
		code, message = "UNAVAILABLE", "Service temporarily unavailable"
	case codes.DeadlineExceeded:
		code, message = "TIMEOUT", "Request timed out"
	}

	return &gqlerror.Error{
		Message: message,
		Extensions: map[string]interface{}{
			"code": code,
		},
	}
}

func handleGRPCError(err error) error {
	if err == nil {
		return nil
	}
	return MapGRPCToGraphQLError(err)
}
