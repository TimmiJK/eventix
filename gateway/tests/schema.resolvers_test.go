package tests

import (
	"context"
	"errors"
	"eventix/gateway/graph"
	"eventix/gateway/graph/model"
	grpcclients "eventix/gateway/internal/grpc_clients"
	authPb "eventix/proto/auth/pb"
	bookingPb "eventix/proto/booking/pb"
	catalogPb "eventix/proto/catalog/pb"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type MockAuthClient struct {
	MockSubmitOrganizerRequest func(context.Context, *authPb.SubmitOrganizerRequestRequest, ...grpc.CallOption) (*authPb.SubmitOrganizerRequestResponse, error)
	MockListOrganizerRequests  func(context.Context, *authPb.ListOrganizerRequestsRequest, ...grpc.CallOption) (*authPb.ListOrganizerRequestsResponse, error)
	MockReviewOrganizerRequest func(context.Context, *authPb.ReviewOrganizerRequestRequest, ...grpc.CallOption) (*authPb.ReviewOrganizerRequestResponse, error)
	MockVerifyEmail            func(context.Context, *authPb.VerifyEmailRequest, ...grpc.CallOption) (*authPb.VerifyEmailResponse, error)
	MockResendVerification     func(context.Context, *authPb.ResendVerificationRequest, ...grpc.CallOption) (*authPb.ResendVerificationResponse, error)
	MockListSessions           func(context.Context, *authPb.ListSessionsRequest, ...grpc.CallOption) (*authPb.ListSessionsResponse, error)
	MockRevokeSession          func(context.Context, *authPb.RevokeSessionRequest, ...grpc.CallOption) (*authPb.RevokeSessionResponse, error)
	MockRegister               func(ctx context.Context, in *authPb.RegisterRequest, opts ...grpc.CallOption) (*authPb.RegisterResponse, error)
	MockLogin                  func(ctx context.Context, in *authPb.LoginRequest, opts ...grpc.CallOption) (*authPb.LoginResponse, error)
	MockLogout                 func(ctx context.Context, in *authPb.LogoutRequest, opts ...grpc.CallOption) (*authPb.LogoutResponse, error)
	MockRefreshToken           func(ctx context.Context, in *authPb.RefreshTokenRequest, opts ...grpc.CallOption) (*authPb.RefreshTokenResponse, error)
	MockValidateToken          func(ctx context.Context, in *authPb.ValidateTokenRequest, opts ...grpc.CallOption) (*authPb.ValidateTokenResponse, error)
	MockGetMe                  func(ctx context.Context, in *authPb.GetMeRequest, opts ...grpc.CallOption) (*authPb.GetMeResponse, error)
}

func (m *MockAuthClient) SubmitOrganizerRequest(ctx context.Context, req *authPb.SubmitOrganizerRequestRequest, opts ...grpc.CallOption) (*authPb.SubmitOrganizerRequestResponse, error) {
	return m.MockSubmitOrganizerRequest(ctx, req, opts...)
}

func (m *MockAuthClient) ListOrganizerRequests(ctx context.Context, req *authPb.ListOrganizerRequestsRequest, opts ...grpc.CallOption) (*authPb.ListOrganizerRequestsResponse, error) {
	return m.MockListOrganizerRequests(ctx, req, opts...)
}

func (m *MockAuthClient) ReviewOrganizerRequest(ctx context.Context, req *authPb.ReviewOrganizerRequestRequest, opts ...grpc.CallOption) (*authPb.ReviewOrganizerRequestResponse, error) {
	return m.MockReviewOrganizerRequest(ctx, req, opts...)
}

func (m *MockAuthClient) VerifyEmail(ctx context.Context, req *authPb.VerifyEmailRequest, opts ...grpc.CallOption) (*authPb.VerifyEmailResponse, error) {
	return m.MockVerifyEmail(ctx, req, opts...)
}

func (m *MockAuthClient) ResendVerification(ctx context.Context, req *authPb.ResendVerificationRequest, opts ...grpc.CallOption) (*authPb.ResendVerificationResponse, error) {
	return m.MockResendVerification(ctx, req, opts...)
}

func (m *MockAuthClient) ListSessions(ctx context.Context, req *authPb.ListSessionsRequest, opts ...grpc.CallOption) (*authPb.ListSessionsResponse, error) {
	return m.MockListSessions(ctx, req, opts...)
}

func (m *MockAuthClient) RevokeSession(ctx context.Context, req *authPb.RevokeSessionRequest, opts ...grpc.CallOption) (*authPb.RevokeSessionResponse, error) {
	return m.MockRevokeSession(ctx, req, opts...)
}

func (m *MockAuthClient) Register(ctx context.Context, in *authPb.RegisterRequest, opts ...grpc.CallOption) (*authPb.RegisterResponse, error) {
	return m.MockRegister(ctx, in, opts...)
}

func (m *MockAuthClient) Login(ctx context.Context, in *authPb.LoginRequest, opts ...grpc.CallOption) (*authPb.LoginResponse, error) {
	return m.MockLogin(ctx, in, opts...)
}

func (m *MockAuthClient) Logout(ctx context.Context, in *authPb.LogoutRequest, opts ...grpc.CallOption) (*authPb.LogoutResponse, error) {
	return m.MockLogout(ctx, in, opts...)
}

func (m *MockAuthClient) RefreshToken(ctx context.Context, in *authPb.RefreshTokenRequest, opts ...grpc.CallOption) (*authPb.RefreshTokenResponse, error) {
	return m.MockRefreshToken(ctx, in, opts...)
}

func (m *MockAuthClient) ValidateToken(ctx context.Context, in *authPb.ValidateTokenRequest, opts ...grpc.CallOption) (*authPb.ValidateTokenResponse, error) {
	return m.MockValidateToken(ctx, in, opts...)
}

func (m *MockAuthClient) GetMe(ctx context.Context, in *authPb.GetMeRequest, opts ...grpc.CallOption) (*authPb.GetMeResponse, error) {
	return m.MockGetMe(ctx, in, opts...)
}

type MockCatalogClient struct {
	MockPublishEvent    func(ctx context.Context, in *catalogPb.PublishEventRequest, opts ...grpc.CallOption) (*catalogPb.PublishEventResponse, error)
	MockGetEvent        func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error)
	MockListEvents      func(ctx context.Context, in *catalogPb.ListEventsRequest, opts ...grpc.CallOption) (*catalogPb.ListEventsResponse, error)
	MockCreateEvent     func(ctx context.Context, in *catalogPb.CreateEventRequest, opts ...grpc.CallOption) (*catalogPb.CreateEventResponse, error)
	MockUpdateEvent     func(ctx context.Context, in *catalogPb.UpdateEventRequest, opts ...grpc.CallOption) (*catalogPb.UpdateEventResponse, error)
	MockDeleteEvent     func(ctx context.Context, in *catalogPb.DeleteEventRequest, opts ...grpc.CallOption) (*catalogPb.DeleteEventResponse, error)
	MockGetManagedEvent func(context.Context, *catalogPb.GetEventRequest) (*catalogPb.GetEventResponse, error)
	MockCancelEvent     func(context.Context, *catalogPb.CancelEventRequest) (*catalogPb.CancelEventResponse, error)
}

func (m *MockCatalogClient) GetManagedEvent(ctx context.Context, in *catalogPb.GetEventRequest, _ ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
	return m.MockGetManagedEvent(ctx, in)
}

func (m *MockCatalogClient) CancelEvent(ctx context.Context, in *catalogPb.CancelEventRequest, _ ...grpc.CallOption) (*catalogPb.CancelEventResponse, error) {
	return m.MockCancelEvent(ctx, in)
}

func (m *MockCatalogClient) PublishEvent(ctx context.Context, in *catalogPb.PublishEventRequest, opts ...grpc.CallOption) (*catalogPb.PublishEventResponse, error) {
	return m.MockPublishEvent(ctx, in, opts...)
}

func (m *MockCatalogClient) GetEvent(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
	return m.MockGetEvent(ctx, in, opts...)
}

func (m *MockCatalogClient) ListEvents(ctx context.Context, in *catalogPb.ListEventsRequest, opts ...grpc.CallOption) (*catalogPb.ListEventsResponse, error) {
	return m.MockListEvents(ctx, in, opts...)
}

func (m *MockCatalogClient) CreateEvent(ctx context.Context, in *catalogPb.CreateEventRequest, opts ...grpc.CallOption) (*catalogPb.CreateEventResponse, error) {
	return m.MockCreateEvent(ctx, in, opts...)
}

func (m *MockCatalogClient) UpdateEvent(ctx context.Context, in *catalogPb.UpdateEventRequest, opts ...grpc.CallOption) (*catalogPb.UpdateEventResponse, error) {
	return m.MockUpdateEvent(ctx, in, opts...)
}

func (m *MockCatalogClient) DeleteEvent(ctx context.Context, in *catalogPb.DeleteEventRequest, opts ...grpc.CallOption) (*catalogPb.DeleteEventResponse, error) {
	return m.MockDeleteEvent(ctx, in, opts...)
}

type MockBookingClient struct {
	bookingPb.BookingServiceClient
	MockCreateBooking  func(context.Context, *bookingPb.CreateBookingRequest) (*bookingPb.CreateBookingResponse, error)
	MockListEventSeats func(context.Context, *bookingPb.ListEventSeatsRequest) (*bookingPb.ListEventSeatsResponse, error)
}

func (m *MockBookingClient) ListEventSeats(ctx context.Context, in *bookingPb.ListEventSeatsRequest, _ ...grpc.CallOption) (*bookingPb.ListEventSeatsResponse, error) {
	return m.MockListEventSeats(ctx, in)
}

func (m *MockBookingClient) CreateBooking(ctx context.Context, in *bookingPb.CreateBookingRequest, _ ...grpc.CallOption) (*bookingPb.CreateBookingResponse, error) {
	return m.MockCreateBooking(ctx, in)
}

func TestPublishEventResolver(t *testing.T) {
	for _, tc := range []struct {
		name        string
		backendErr  error
		wantErrCode string
	}{
		{name: "Success"},
		{name: "Version conflict", backendErr: status.Error(codes.Aborted, "event was changed"), wantErrCode: "CONFLICT"},
		{name: "Inventory not ready", backendErr: status.Error(codes.FailedPrecondition, "event cannot be published"), wantErrCode: "FAILED_PRECONDITION"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clients := &grpcclients.Clients{Catalog: &MockCatalogClient{
				MockPublishEvent: func(ctx context.Context, req *catalogPb.PublishEventRequest, _ ...grpc.CallOption) (*catalogPb.PublishEventResponse, error) {
					md, ok := metadata.FromOutgoingContext(ctx)
					require.True(t, ok)
					assert.Equal(t, []string{"Bearer jwt-access-token"}, md.Get("authorization"))
					assert.Equal(t, "event-1", req.GetEventId())
					assert.Equal(t, int64(7), req.GetExpectedVersion())
					return &catalogPb.PublishEventResponse{Version: 8}, tc.backendErr
				},
			}}
			version, err := graph.NewResolver(clients).Mutation().PublishEvent(
				context.WithValue(t.Context(), "accessTokenKey", "jwt-access-token"), "event-1", 7,
			)
			if tc.wantErrCode == "" {
				require.NoError(t, err)
				assert.Equal(t, int64(8), version)
			} else {
				var gqlErr *gqlerror.Error
				require.ErrorAs(t, err, &gqlErr)
				assert.Equal(t, tc.wantErrCode, gqlErr.Extensions["code"])
				assert.Zero(t, version)
			}
		})
	}
}

func TestCreateBookingResolver(t *testing.T) {
	input := model.CreateBookingInput{
		EventID: "event-1", SeatNumbers: []int64{2147483648, 2147483649}, IdempotencyKey: "booking-retry-key",
	}
	ctx := context.WithValue(t.Context(), "accessTokenKey", "jwt-access-token")
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer previous"))

	for _, tc := range []struct {
		name        string
		booking     *bookingPb.Booking
		backendErr  error
		wantErrCode string
	}{
		{
			name: "Success with int64 seats and amounts",
			booking: &bookingPb.Booking{
				Id: "booking-1", EventId: input.EventID, UserId: "buyer-1",
				Status: bookingPb.BookingStatus_BOOKING_STATUS_HELD, SeatNumbers: input.SeatNumbers,
				UnitPriceMinor: 2147483648, TotalAmountMinor: 4294967296, Currency: "RUB",
				ExpiresAt: "2030-01-01T10:10:00Z", CreatedAt: "2030-01-01T10:00:00Z", UpdatedAt: "2030-01-01T10:00:00Z",
			},
		},
		{name: "Unavailable seats", backendErr: status.Error(codes.Aborted, "seats unavailable"), wantErrCode: "CONFLICT"},
		{name: "Missing booking", wantErrCode: "INTERNAL"},
		{name: "Unexpected status", booking: &bookingPb.Booking{}, wantErrCode: "INTERNAL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &MockBookingClient{
				MockCreateBooking: func(ctx context.Context, req *bookingPb.CreateBookingRequest) (*bookingPb.CreateBookingResponse, error) {
					md, ok := metadata.FromOutgoingContext(ctx)
					require.True(t, ok)
					assert.Equal(t, []string{"Bearer jwt-access-token"}, md.Get("authorization"))
					assert.Equal(t, input.EventID, req.GetEventId())
					assert.Equal(t, input.SeatNumbers, req.GetSeatNumbers())
					assert.Equal(t, input.IdempotencyKey, req.GetIdempotencyKey())
					return &bookingPb.CreateBookingResponse{Booking: tc.booking}, tc.backendErr
				},
			}
			resolver := graph.NewResolver(&grpcclients.Clients{Booking: mock})
			result, err := resolver.Mutation().CreateBooking(ctx, input)
			if tc.wantErrCode != "" {
				var gqlErr *gqlerror.Error
				require.ErrorAs(t, err, &gqlErr)
				assert.Equal(t, tc.wantErrCode, gqlErr.Extensions["code"])
				assert.Nil(t, result)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, &model.Booking{
				ID: tc.booking.Id, EventID: tc.booking.EventId, UserID: tc.booking.UserId,
				Status: model.BookingStatusHeld, SeatNumbers: tc.booking.SeatNumbers,
				UnitPriceMinor: tc.booking.UnitPriceMinor, TotalAmountMinor: tc.booking.TotalAmountMinor,
				Currency: tc.booking.Currency, ExpiresAt: tc.booking.ExpiresAt,
				CreatedAt: tc.booking.CreatedAt, UpdatedAt: tc.booking.UpdatedAt,
			}, result)
		})
	}
}

func TestEventSeatsResolver(t *testing.T) {
	after, size, next := int64(42), int32(2), int64(48)
	for _, tc := range []struct {
		name string
		next *int64
	}{
		{name: "NextPage", next: &next},
		{name: "LastPage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &MockBookingClient{MockListEventSeats: func(ctx context.Context, req *bookingPb.ListEventSeatsRequest) (*bookingPb.ListEventSeatsResponse, error) {
				md, _ := metadata.FromOutgoingContext(ctx)
				assert.Empty(t, md.Get("authorization"))
				assert.Equal(t, "event-1", req.GetEventId())
				assert.Equal(t, after, req.GetAfterSeatNumber())
				assert.Equal(t, size, req.GetPageSize())
				return &bookingPb.ListEventSeatsResponse{
					Seats:               []*bookingPb.EventSeat{{SeatNumber: next, Status: bookingPb.EventSeatStatus_EVENT_SEAT_STATUS_AVAILABLE}},
					NextAfterSeatNumber: tc.next,
				}, nil
			}}
			resolver := graph.NewResolver(&grpcclients.Clients{Booking: mock})
			page, err := resolver.Query().EventSeats(t.Context(), "event-1", &after, &size)
			require.NoError(t, err)
			require.Len(t, page.Seats, 1)
			assert.Equal(t, next, page.Seats[0].SeatNumber)
			assert.Equal(t, model.EventSeatStatusAvailable, page.Seats[0].Status)
			assert.Equal(t, tc.next, page.NextAfterSeatNumber)
		})
	}
}

func TestManagedEventAndCancelEventResolvers(t *testing.T) {
	ctx := context.WithValue(t.Context(), "accessTokenKey", "jwt-access-token")
	assertAuth := func(ctx context.Context) {
		md, _ := metadata.FromOutgoingContext(ctx)
		assert.Equal(t, []string{"Bearer jwt-access-token"}, md.Get("authorization"))
	}
	mock := &MockCatalogClient{
		MockGetManagedEvent: func(ctx context.Context, req *catalogPb.GetEventRequest) (*catalogPb.GetEventResponse, error) {
			assertAuth(ctx)
			assert.Equal(t, "event-1", req.GetEventId())
			return &catalogPb.GetEventResponse{Event: &catalogPb.Event{
				Id: "event-1", EventDate: "2030-01-01T10:00:00Z", Status: "PUBLISHED", Version: 2,
			}}, nil
		},
		MockCancelEvent: func(ctx context.Context, req *catalogPb.CancelEventRequest) (*catalogPb.CancelEventResponse, error) {
			assertAuth(ctx)
			assert.Equal(t, "event-1", req.GetEventId())
			assert.Equal(t, int64(2), req.GetExpectedVersion())
			return &catalogPb.CancelEventResponse{Version: 3}, nil
		},
	}
	resolver := graph.NewResolver(&grpcclients.Clients{Catalog: mock})
	event, err := resolver.Query().ManagedEvent(ctx, "event-1")
	require.NoError(t, err)
	require.NotNil(t, event)
	assert.Equal(t, "PUBLISHED", event.Status)
	version, err := resolver.Mutation().CancelEvent(ctx, event.ID, event.Version)
	require.NoError(t, err)
	assert.Equal(t, int64(3), version)
}

func TestBookingAndPublishResolvers_RequireAccessToken(t *testing.T) {
	resolver := graph.NewResolver(&grpcclients.Clients{})
	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{"publishEvent", func(ctx context.Context) error {
			_, err := resolver.Mutation().PublishEvent(ctx, "event-1", 1)
			return err
		}},
		{"managedEvent", func(ctx context.Context) error {
			_, err := resolver.Query().ManagedEvent(ctx, "event-1")
			return err
		}},
		{"cancelEvent", func(ctx context.Context) error {
			_, err := resolver.Mutation().CancelEvent(ctx, "event-1", 2)
			return err
		}},
		{"createBooking", func(ctx context.Context) error {
			_, err := resolver.Mutation().CreateBooking(ctx, model.CreateBookingInput{})
			return err
		}},
		{"confirmBooking", func(ctx context.Context) error {
			_, err := resolver.Mutation().ConfirmBooking(ctx, "booking-1")
			return err
		}},
		{"cancelBooking", func(ctx context.Context) error {
			_, err := resolver.Mutation().CancelBooking(ctx, "booking-1")
			return err
		}},
		{"addEventSeats", func(ctx context.Context) error {
			_, err := resolver.Mutation().AddEventSeats(ctx, model.AddEventSeatsInput{})
			return err
		}},
		{"booking", func(ctx context.Context) error { _, err := resolver.Query().Booking(ctx, "booking-1"); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gqlErr *gqlerror.Error
			require.ErrorAs(t, tc.call(t.Context()), &gqlErr)
			assert.Equal(t, "UNAUTHORIZED", gqlErr.Extensions["code"])
		})
	}
}

func TestAuthResolver_Success(t *testing.T) {
	mockAuth := &MockAuthClient{
		MockRegister: func(ctx context.Context, in *authPb.RegisterRequest, opts ...grpc.CallOption) (*authPb.RegisterResponse, error) {
			assert.Equal(t, "test@example.com", in.Email)
			assert.Equal(t, "password123", in.Password)
			assert.Equal(t, "Test User", in.Name)

			return &authPb.RegisterResponse{VerificationId: "verification-123"}, nil
		},
		MockLogin: func(ctx context.Context, in *authPb.LoginRequest, opts ...grpc.CallOption) (*authPb.LoginResponse, error) {
			assert.Equal(t, "test@example.com", in.Email)
			assert.Equal(t, "password123", in.Password)

			return &authPb.LoginResponse{
				UserId:       "user-123",
				AccessToken:  "access-token123",
				RefreshToken: "refresh-token123",
				ExpiresIn:    900,
			}, nil
		},

		MockLogout: func(ctx context.Context, in *authPb.LogoutRequest, opts ...grpc.CallOption) (*authPb.LogoutResponse, error) {
			assert.Equal(t, "refresh-token123", in.RefreshToken)

			return &authPb.LogoutResponse{
				Success: true,
			}, nil
		},
	}

	mockCatalog := &MockCatalogClient{}
	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}
	t.Run("Register", func(t *testing.T) {
		registerInput := model.RegisterInput{
			Email:    "test@example.com",
			Password: "password123",
			Name:     "Test User",
		}

		result, err := resolver.Mutation().Register(context.Background(), registerInput)

		require.NoError(t, err)
		assert.Equal(t, "verification-123", result.VerificationID)
	})

	t.Run("Login", func(t *testing.T) {
		loginInput := model.LoginInput{
			Email:    "test@example.com",
			Password: "password123",
		}

		result, err := resolver.Mutation().Login(context.Background(), loginInput)
		require.NoError(t, err)
		assert.Equal(t, "user-123", result.UserID)
		assert.Equal(t, "access-token123", result.AccessToken)
		assert.Equal(t, "refresh-token123", result.RefreshToken)
		assert.Equal(t, int64(900), result.ExpiresIn)
	})

	t.Run("Logout", func(t *testing.T) {
		result, err := resolver.Mutation().Logout(context.Background(), "refresh-token123")
		require.NoError(t, err)
		assert.True(t, result)
	})
}

func assertPublicGraphQLError(t *testing.T, err error, code, message string) {
	t.Helper()
	var gqlErr *gqlerror.Error
	require.ErrorAs(t, err, &gqlErr)
	assert.Equal(t, message, gqlErr.Message)
	assert.Equal(t, map[string]interface{}{"code": code}, gqlErr.Extensions)
}

func TestEmailVerificationResolvers(t *testing.T) {
	const id = "verification-123"
	for _, tc := range []struct {
		name       string
		result     bool
		backendErr error
	}{
		{name: "Accepted", result: true},
		{name: "NotAccepted"},
		{name: "Unavailable", backendErr: status.Error(codes.Unavailable, "auth is down")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &MockAuthClient{
				MockVerifyEmail: func(_ context.Context, req *authPb.VerifyEmailRequest, _ ...grpc.CallOption) (*authPb.VerifyEmailResponse, error) {
					assert.Equal(t, id, req.GetVerificationId())
					assert.Equal(t, "001234", req.GetCode())
					return &authPb.VerifyEmailResponse{Verified: tc.result}, tc.backendErr
				},
				MockResendVerification: func(_ context.Context, req *authPb.ResendVerificationRequest, _ ...grpc.CallOption) (*authPb.ResendVerificationResponse, error) {
					assert.Equal(t, id, req.GetVerificationId())
					return &authPb.ResendVerificationResponse{Accepted: tc.result}, tc.backendErr
				},
			}
			mutations := graph.NewResolver(&grpcclients.Clients{Auth: client}).Mutation()
			verified, verifyErr := mutations.VerifyEmail(t.Context(), id, "001234")
			resent, resendErr := mutations.ResendVerification(t.Context(), id)
			if tc.backendErr != nil {
				assertPublicGraphQLError(t, verifyErr, "UNAVAILABLE", "Service temporarily unavailable")
				assertPublicGraphQLError(t, resendErr, "UNAVAILABLE", "Service temporarily unavailable")
			} else {
				require.NoError(t, verifyErr)
				require.NoError(t, resendErr)
			}
			assert.Equal(t, tc.result, verified)
			assert.Equal(t, tc.result, resent)
		})
	}
}

func TestMapGRPCToGraphQLError_HidesBackendDetails(t *testing.T) {
	for _, tc := range []struct {
		status  codes.Code
		code    string
		message string
	}{
		{codes.Internal, "INTERNAL", "Internal server error"},
		{codes.InvalidArgument, "BAD_REQUEST", "Invalid request"},
		{codes.PermissionDenied, "FORBIDDEN", "Access denied"},
		{codes.ResourceExhausted, "RESOURCE_EXHAUSTED", "Limit reached"},
	} {
		t.Run(tc.status.String(), func(t *testing.T) {
			backendErr, err := status.New(tc.status, "backend diagnostic").WithDetails(&errdetails.ErrorInfo{
				Reason: "PRIVATE_DIAGNOSTIC", Metadata: map[string]string{"component": "database"},
			})
			require.NoError(t, err)
			assertPublicGraphQLError(t, graph.MapGRPCToGraphQLError(backendErr.Err()), tc.code, tc.message)
		})
	}
}

func TestAuthResolver_Error(t *testing.T) {
	mockAuth := &MockAuthClient{
		MockRegister: func(ctx context.Context, in *authPb.RegisterRequest, opts ...grpc.CallOption) (*authPb.RegisterResponse, error) {
			assert.Equal(t, "test@user.com", in.Email)
			assert.Equal(t, "pass12445667Word", in.Password)
			assert.Equal(t, "Common User", in.Name)

			return nil, errors.New("registration failed")
		},
		MockLogin: func(ctx context.Context, in *authPb.LoginRequest, opts ...grpc.CallOption) (*authPb.LoginResponse, error) {
			assert.Equal(t, "test@user.com", in.Email)
			assert.Equal(t, "pass12445667Word", in.Password)

			return nil, errors.New("login failed")
		},
		MockLogout: func(ctx context.Context, in *authPb.LogoutRequest, opts ...grpc.CallOption) (*authPb.LogoutResponse, error) {
			assert.Equal(t, "refresh-token123", in.RefreshToken)

			return nil, errors.New("logout failed")
		},
	}

	mockCatalog := &MockCatalogClient{}
	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}
	t.Run("RegisterError", func(t *testing.T) {
		registerInput := model.RegisterInput{
			Email:    "test@user.com",
			Password: "pass12445667Word",
			Name:     "Common User",
		}

		result, err := resolver.Mutation().Register(context.Background(), registerInput)

		require.Error(t, err)
		assert.Empty(t, result)
		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})

	t.Run("LoginError", func(t *testing.T) {
		loginInput := model.LoginInput{
			Email:    "test@user.com",
			Password: "pass12445667Word",
		}

		result, err := resolver.Mutation().Login(context.Background(), loginInput)

		require.Error(t, err)
		assert.Empty(t, result)
		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})

	t.Run("LogoutError", func(t *testing.T) {
		result, err := resolver.Mutation().Logout(context.Background(), "refresh-token123")

		require.Error(t, err)
		assert.False(t, result)
		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})
}

func catalogResolverContext() context.Context {
	return context.WithValue(context.Background(), "accessTokenKey", "test-access-token")
}

func TestCatalogResolvers_Success(t *testing.T) {
	assertBearer := func(ctx context.Context) {
		md, ok := metadata.FromOutgoingContext(ctx)
		assert.True(t, ok)
		assert.Equal(t, []string{"Bearer test-access-token"}, md.Get("authorization"))
	}
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockCreateEvent: func(ctx context.Context, in *catalogPb.CreateEventRequest, opts ...grpc.CallOption) (*catalogPb.CreateEventResponse, error) {
			assertBearer(ctx)
			return &catalogPb.CreateEventResponse{
				Event: &catalogPb.Event{
					Id:             "newID-12355",
					Title:          in.Title,
					Description:    in.Description,
					Venue:          in.Venue,
					EventDate:      in.EventDate,
					TotalSeats:     in.TotalSeats,
					AvailableSeats: in.TotalSeats,
					PriceMinor:     in.PriceMinor,
					Currency:       in.Currency,
					Version:        1,
				},
			}, nil
		},
		MockUpdateEvent: func(ctx context.Context, in *catalogPb.UpdateEventRequest, opts ...grpc.CallOption) (*catalogPb.UpdateEventResponse, error) {
			assertBearer(ctx)
			assert.Empty(t, in.Title)
			assert.Empty(t, in.Description)
			assert.Empty(t, in.EventDate)
			assert.Zero(t, in.PriceMinor)
			assert.Zero(t, in.TotalSeats)
			assert.Equal(t, int64(1), in.ExpectedVersion)
			assert.Equal(t, []string{"venue"}, in.GetUpdateMask().GetPaths())

			return &catalogPb.UpdateEventResponse{
				Event: &catalogPb.Event{
					Id:             in.EventId,
					Title:          "New Event",
					Description:    "Something about event",
					Venue:          in.Venue,
					EventDate:      "2026-05-05T21:00:00Z",
					TotalSeats:     150,
					AvailableSeats: 150,
					PriceMinor:     9999,
					Currency:       "RUB",
					Version:        2,
				},
			}, nil
		},
		MockDeleteEvent: func(ctx context.Context, in *catalogPb.DeleteEventRequest, opts ...grpc.CallOption) (*catalogPb.DeleteEventResponse, error) {
			assertBearer(ctx)
			assert.Equal(t, "newID-12355", in.EventId)

			return &catalogPb.DeleteEventResponse{
				Success: true,
			}, nil
		},
		MockGetEvent: func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
			assert.Equal(t, "newID-12355", in.EventId)

			return &catalogPb.GetEventResponse{
				Event: &catalogPb.Event{
					Id:             in.EventId,
					Title:          "New Event",
					Description:    "Something about event",
					Venue:          "Los-Angeles",
					EventDate:      "2026-05-05T21:00:00Z",
					TotalSeats:     150,
					AvailableSeats: 150,
					PriceMinor:     9999,
				},
			}, nil
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	var eventID string
	title := "New Event"
	description := "Something about event"
	venue := "Los-Angeles"
	eventDate := time.Date(2026, time.May, 5, 21, 00, 00, 00, time.UTC)
	totalSeats := int64(150)
	price := int64(9999)
	t.Run("CreateEvent", func(t *testing.T) {
		createEventInput := model.CreateEventInput{
			Title:       title,
			Description: &description,
			Venue:       venue,
			EventDate:   eventDate,
			TotalSeats:  totalSeats,
			PriceMinor:  price,
			Currency:    "RUB",
		}

		ctx := catalogResolverContext()
		result, err := resolver.Mutation().CreateEvent(ctx, createEventInput)

		require.NoError(t, err)
		assert.Equal(t, "newID-12355", result.ID)
		assert.Equal(t, title, result.Title)
		assert.Equal(t, &description, result.Description)
		assert.Equal(t, venue, result.Venue)
		assert.Equal(t, eventDate, result.EventDate)
		assert.Equal(t, totalSeats, result.TotalSeats)
		assert.Equal(t, totalSeats, result.AvailableSeats)
		assert.Equal(t, price, result.PriceMinor)

		assert.Equal(t, int64(1), result.Version)
		assert.Equal(t, "RUB", result.Currency)
		eventID = result.ID
	})

	t.Run("UpdateEvent", func(t *testing.T) {
		newVenue := "Washington"

		updateEventInput := model.UpdateEventInput{
			Title:           &title,
			Description:     &description,
			Venue:           &newVenue,
			EventDate:       &eventDate,
			PriceMinor:      &price,
			ExpectedVersion: 1,
			UpdateMask:      []model.EventField{"venue"},
		}

		ctx := catalogResolverContext()
		result, err := resolver.Mutation().UpdateEvent(ctx, eventID, updateEventInput)

		require.NoError(t, err)
		assert.Equal(t, eventID, result.ID)
		assert.Equal(t, title, result.Title)
		assert.Equal(t, &description, result.Description)
		assert.Equal(t, newVenue, result.Venue)
		assert.Equal(t, eventDate, result.EventDate)
		assert.Equal(t, int64(150), result.TotalSeats)
		assert.Equal(t, int64(150), result.AvailableSeats)
		assert.Equal(t, price, result.PriceMinor)
	})

	t.Run("DeleteEvent", func(t *testing.T) {
		ctx := catalogResolverContext()
		result, err := resolver.Mutation().DeleteEvent(ctx, eventID, 2)

		require.NoError(t, err)
		assert.True(t, result)
	})
}

func TestCatalogResolvers_UpdateEvent_InfersMaskAndFormatsDate(t *testing.T) {
	eventDate := time.Date(2030, time.January, 1, 21, 0, 0, 0, time.FixedZone("UTC+3", 3*60*60))
	description := ""
	client := &MockCatalogClient{
		MockUpdateEvent: func(ctx context.Context, in *catalogPb.UpdateEventRequest, opts ...grpc.CallOption) (*catalogPb.UpdateEventResponse, error) {
			assert.Equal(t, int64(7), in.GetExpectedVersion())
			assert.Equal(t, []string{"description", "event_date"}, in.GetUpdateMask().GetPaths())
			assert.Equal(t, "2030-01-01T21:00:00+03:00", in.GetEventDate())
			assert.Empty(t, in.GetDescription())
			return &catalogPb.UpdateEventResponse{
				Event: &catalogPb.Event{
					Id: in.GetEventId(), EventDate: in.GetEventDate(), Version: 8,
				},
			}, nil
		},
	}
	resolver := &graph.Resolver{Clients: &grpcclients.Clients{Catalog: client}}

	result, err := resolver.Mutation().UpdateEvent(catalogResolverContext(), "event-id", model.UpdateEventInput{
		Description: &description, EventDate: &eventDate, ExpectedVersion: 7,
	})
	require.NoError(t, err)
	assert.True(t, eventDate.Equal(result.EventDate))
	assert.Equal(t, int64(8), result.Version)
}

func TestCatalogResolvers_Error(t *testing.T) {
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockCreateEvent: func(ctx context.Context, in *catalogPb.CreateEventRequest, opts ...grpc.CallOption) (*catalogPb.CreateEventResponse, error) {
			return nil, errors.New("failed to create an event")
		},
		MockUpdateEvent: func(ctx context.Context, in *catalogPb.UpdateEventRequest, opts ...grpc.CallOption) (*catalogPb.UpdateEventResponse, error) {
			return nil, errors.New("failed to update an event")
		},
		MockDeleteEvent: func(ctx context.Context, in *catalogPb.DeleteEventRequest, opts ...grpc.CallOption) (*catalogPb.DeleteEventResponse, error) {
			return nil, errors.New("failed to delete an event")
		},
		MockGetEvent: func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
			return &catalogPb.GetEventResponse{
				Event: &catalogPb.Event{
					Id:             in.EventId,
					Title:          "New Event",
					Description:    "Something about event",
					Venue:          "Los-Angeles",
					EventDate:      "2026-05-05T21:00:00Z",
					TotalSeats:     150,
					AvailableSeats: 150,
					PriceMinor:     9999,
				},
			}, nil
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	title := "New Event"
	description := "Something about event"
	venue := "Los-Angeles"
	eventDate := time.Date(2026, time.May, 5, 21, 00, 00, 00, time.Local)
	totalSeats := int64(150)
	price := int64(9999)
	t.Run("CreateEventError", func(t *testing.T) {
		createEventInput := model.CreateEventInput{
			Title:       title,
			Description: &description,
			Venue:       venue,
			EventDate:   eventDate,
			TotalSeats:  totalSeats,
			PriceMinor:  price,
			Currency:    "RUB",
		}

		result, err := resolver.Mutation().CreateEvent(catalogResolverContext(), createEventInput)
		require.Error(t, err)
		assert.Empty(t, result)

		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})

	t.Run("UpdateEventError", func(t *testing.T) {
		updateEventInput := model.UpdateEventInput{
			Title:           &title,
			Description:     &description,
			Venue:           &venue,
			EventDate:       &eventDate,
			PriceMinor:      &price,
			ExpectedVersion: 1,
		}

		result, err := resolver.Mutation().UpdateEvent(catalogResolverContext(), "event-id-1433", updateEventInput)
		require.Error(t, err)
		assert.Empty(t, result)

		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})

	t.Run("DeleteEventError", func(t *testing.T) {
		result, err := resolver.Mutation().DeleteEvent(catalogResolverContext(), "event-id-1433", 1)

		require.Error(t, err)
		assert.False(t, result)

		assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
	})
}

func TestGetEventResolvers_Success(t *testing.T) {
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockGetEvent: func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
			assert.Equal(t, "event-id-1566", in.EventId)

			return &catalogPb.GetEventResponse{
				Event: &catalogPb.Event{
					Id:             in.EventId,
					Title:          "Event1234",
					Description:    "something...",
					Venue:          "London",
					EventDate:      "2025-12-31T20:00:00Z",
					TotalSeats:     1000,
					AvailableSeats: 670,
					PriceMinor:     41212,
				},
			}, nil
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	description := "something..."
	result, err := resolver.Query().GetEvent(context.Background(), "event-id-1566")
	require.NoError(t, err)
	assert.Equal(t, "event-id-1566", result.ID)
	assert.Equal(t, "Event1234", result.Title)
	assert.Equal(t, &description, result.Description)
	assert.Equal(t, "London", result.Venue)
	assert.Equal(t, time.Date(2025, 12, 31, 20, 00, 00, 00, time.UTC), result.EventDate)
	assert.Equal(t, int64(1000), result.TotalSeats)
	assert.Equal(t, int64(670), result.AvailableSeats)
	assert.Equal(t, int64(41212), result.PriceMinor)
}

func TestGetEventResolvers_Error(t *testing.T) {
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockGetEvent: func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
			return nil, errors.New("failed to get event")
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	result, err := resolver.Query().GetEvent(context.Background(), "event-id-1566")
	require.Error(t, err)
	assert.Empty(t, result)

	assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
}

func TestListEventsResolvers_Success(t *testing.T) {
	testData := []*catalogPb.Event{
		&catalogPb.Event{
			Id:             "event-id-1",
			Title:          "New awesome event",
			Description:    "Welcome to .....",
			Venue:          "London",
			EventDate:      "2025-10-25T20:00:00Z",
			TotalSeats:     int64(500),
			AvailableSeats: int64(500),
			PriceMinor:     15050,
		},
		&catalogPb.Event{
			Id:             "event-id-2",
			Title:          "Event",
			Description:    "something...",
			Venue:          "Amsterdam",
			EventDate:      "2025-12-31T20:00:00Z",
			TotalSeats:     int64(1567),
			AvailableSeats: int64(1200),
			PriceMinor:     9999,
		},
	}
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockListEvents: func(ctx context.Context, in *catalogPb.ListEventsRequest, opts ...grpc.CallOption) (*catalogPb.ListEventsResponse, error) {
			assert.Equal(t, int32(1), in.Page)
			assert.Equal(t, int32(20), in.PageSize)
			assert.Equal(t, "event", in.SearchQuery)

			return &catalogPb.ListEventsResponse{
				Events:     testData,
				TotalCount: 2,
				Page:       in.Page,
				PageSize:   in.PageSize,
			}, nil
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	searchQuery := "event"
	input := model.ListEventsInput{
		Page:        1,
		PageSize:    20,
		SearchQuery: &searchQuery,
	}

	result, err := resolver.Query().ListEvents(context.Background(), input)
	require.NoError(t, err)

	assert.Equal(t, int32(2), result.TotalCount)
	assert.Equal(t, int32(1), result.Page)
	assert.Equal(t, int32(20), result.PageSize)
	for i, event := range result.Events {
		parseDate, _ := time.Parse(time.RFC3339, testData[i].EventDate)
		assert.Equal(t, testData[i].Id, event.ID)
		assert.Equal(t, testData[i].Title, event.Title)
		assert.Equal(t, &testData[i].Description, event.Description)
		assert.Equal(t, testData[i].Venue, event.Venue)
		assert.Equal(t, parseDate, event.EventDate)
		assert.Equal(t, testData[i].TotalSeats, event.TotalSeats)
		assert.Equal(t, testData[i].AvailableSeats, event.AvailableSeats)
		assert.Equal(t, testData[i].PriceMinor, event.PriceMinor)
	}
}

func TestListEventsResolvers_Error(t *testing.T) {
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockListEvents: func(ctx context.Context, in *catalogPb.ListEventsRequest, opts ...grpc.CallOption) (*catalogPb.ListEventsResponse, error) {
			assert.Equal(t, int32(1), in.Page)
			assert.Equal(t, int32(20), in.PageSize)
			assert.Equal(t, "event", in.SearchQuery)

			return nil, errors.New("failed to get list of events")
		},
	}

	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}

	searchQuery := "event"
	input := model.ListEventsInput{
		Page:        1,
		PageSize:    20,
		SearchQuery: &searchQuery,
	}
	result, err := resolver.Query().ListEvents(context.Background(), input)
	require.Error(t, err)
	assert.Empty(t, result)

	assertPublicGraphQLError(t, err, "INTERNAL", "Internal server error")
}

func TestGetEventResolvers_NotFoundError(t *testing.T) {
	mockAuth := &MockAuthClient{}
	mockCatalog := &MockCatalogClient{
		MockGetEvent: func(ctx context.Context, in *catalogPb.GetEventRequest, opts ...grpc.CallOption) (*catalogPb.GetEventResponse, error) {
			return nil, status.Error(codes.NotFound, "event not found")
		},
	}
	resolver := &graph.Resolver{
		Clients: &grpcclients.Clients{
			Auth:    mockAuth,
			Catalog: mockCatalog,
		},
	}
	result, err := resolver.Query().GetEvent(context.Background(), "non-existent-id")
	require.Error(t, err)
	assert.Empty(t, result)
	assertPublicGraphQLError(t, err, "NOT_FOUND", "Resource not found")
}

func TestGetMeResolver_Success(t *testing.T) {
	mockAuth := &MockAuthClient{
		MockGetMe: func(ctx context.Context, in *authPb.GetMeRequest, _ ...grpc.CallOption) (*authPb.GetMeResponse, error) {
			require.NotNil(t, in)
			md, ok := metadata.FromOutgoingContext(ctx)
			require.True(t, ok)
			assert.Equal(t, []string{"Bearer test-access-token"}, md.Get("authorization"))
			return &authPb.GetMeResponse{
				UserId: "test-user", Email: "test@example.com", Name: "Test User",
				Role: "user", CreatedAt: "2026-05-05T21:00:00Z",
			}, nil
		},
	}
	resolver := graph.NewResolver(&grpcclients.Clients{Auth: mockAuth})
	ctx := context.WithValue(context.Background(), "accessTokenKey", "test-access-token")

	resp, err := resolver.Query().GetMe(ctx)
	require.NoError(t, err)
	assert.Equal(t, &model.GetMePayload{
		UserID: "test-user", Email: "test@example.com", Name: "Test User",
		Role: "user", CreatedAt: "2026-05-05T21:00:00Z",
	}, resp)
}

func TestGetMeResolver_Error(t *testing.T) {
	t.Run("MissingAccessToken", func(t *testing.T) {
		resolver := graph.NewResolver(&grpcclients.Clients{Auth: &MockAuthClient{}})
		resp, err := resolver.Query().GetMe(context.Background())
		require.Error(t, err)
		assert.Nil(t, resp)
		var gqlErr *gqlerror.Error
		require.ErrorAs(t, err, &gqlErr)
		assert.Equal(t, "UNAUTHORIZED", gqlErr.Extensions["code"])
		assert.Equal(t, "Authentication required or invalid credentials", gqlErr.Message)
	})

	t.Run("AuthRejectsToken", func(t *testing.T) {
		mockAuth := &MockAuthClient{
			MockGetMe: func(context.Context, *authPb.GetMeRequest, ...grpc.CallOption) (*authPb.GetMeResponse, error) {
				return nil, status.Error(codes.Unauthenticated, "invalid access token")
			},
		}
		resolver := graph.NewResolver(&grpcclients.Clients{Auth: mockAuth})
		ctx := context.WithValue(context.Background(), "accessTokenKey", "test-access-token")

		resp, err := resolver.Query().GetMe(ctx)
		require.Error(t, err)
		assert.Nil(t, resp)
		var gqlErr *gqlerror.Error
		require.ErrorAs(t, err, &gqlErr)
		assert.Equal(t, "UNAUTHORIZED", gqlErr.Extensions["code"])
		assert.Equal(t, "Authentication required or invalid credentials", gqlErr.Message)
	})
}
