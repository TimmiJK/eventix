package tests

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"eventix/pkg/helpers"
	jwtTokens "eventix/pkg/jwt"
	"eventix/pkg/kafkaevent"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func publishMalformedInventory(t *testing.T, broker string, config *tls.Config) {
	t.Helper()
	transport := &kafka.Transport{TLS: config}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: kafkaevent.BookingInventoryTopic,
		BatchSize: 1, RequiredAcks: kafka.RequireAll, Transport: transport,
	}
	defer func() { assert.NoError(t, writer.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	require.NoError(t, writer.WriteMessages(ctx, kafka.Message{Value: []byte("malformed")}))
}

type GraphQLRequest struct {
	Query     string                 `json:"query"`
	Variables map[string]interface{} `json:"variables,omitempty"`
}

type GraphQLResponse struct {
	Data   interface{} `json:"data"`
	Errors []struct {
		Message    string                 `json:"message"`
		Extensions map[string]interface{} `json:"extensions"`
	} `json:"errors,omitempty"`
}

func executeGraphQLWithToken(t *testing.T, gatewayURL, query string, variables map[string]interface{}, accessToken string) GraphQLResponse {
	t.Helper()
	reqBody := GraphQLRequest{
		Query:     query,
		Variables: variables,
	}

	jsonBody, err := json.Marshal(reqBody)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gatewayURL+"/query", bytes.NewReader(jsonBody))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if accessToken != "" {
		req.Header.Set("Authorization", "Bearer "+accessToken)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	var gqlResp GraphQLResponse
	err = json.NewDecoder(resp.Body).Decode(&gqlResp)
	require.NoError(t, err)

	return gqlResp
}

func registerTest(t *testing.T, gatewayURL, email, password, name string) GraphQLResponse {
	t.Helper()
	registerQuery := `
		mutation Register($input: RegisterInput!) {
			register(input: $input) { verificationId }
		}
	`

	registerVars := map[string]interface{}{
		"input": map[string]interface{}{
			"email":    email,
			"password": password,
			"name":     name,
		},
	}
	resp := executeGraphQLWithToken(t, gatewayURL, registerQuery, registerVars, "")
	return resp
}

func verificationID(t *testing.T, registered GraphQLResponse) string {
	t.Helper()
	require.Empty(t, registered.Errors)
	data, ok := registered.Data.(map[string]interface{})
	require.True(t, ok)
	payload, ok := data["register"].(map[string]interface{})
	require.True(t, ok)
	id, ok := payload["verificationId"].(string)
	require.True(t, ok)
	require.NotEmpty(t, id)
	return id
}

func verifyRegisteredEmail(t *testing.T, env e2eGateway, registered GraphQLResponse) {
	t.Helper()
	id := verificationID(t, registered)
	code := helpers.ReadTestVerificationCode(t, env.DB, id)
	resp := executeGraphQLWithToken(t, env.GatewayURL,
		`mutation($id: ID!, $code: String!) { verifyEmail(verificationId: $id, code: $code) }`,
		map[string]interface{}{"id": id, "code": code}, "")
	require.Empty(t, resp.Errors)
	require.Equal(t, map[string]interface{}{"verifyEmail": true}, resp.Data)
}

func registerAndLoginHTTP(t *testing.T, env e2eGateway, email, password, name string) map[string]interface{} {
	t.Helper()
	verifyRegisteredEmail(t, env, registerTest(t, env.GatewayURL, email, password, name))
	resp := executeGraphQLWithToken(t, env.GatewayURL,
		`mutation($input: LoginInput!) { login(input: $input) { userId accessToken refreshToken } }`,
		map[string]interface{}{"input": map[string]interface{}{"email": email, "password": password}}, "")
	require.Empty(t, resp.Errors)
	data, ok := resp.Data.(map[string]interface{})
	require.True(t, ok)
	payload, ok := data["login"].(map[string]interface{})
	require.True(t, ok)
	require.NotEmpty(t, payload["accessToken"])
	return payload
}

func TestE2E_RegisterLoginRefreshAndLogout_Success(t *testing.T) {
	env := startAuthGateway(t)
	gatewayURL := env.GatewayURL

	email := "e2e-test@example.com"
	password := "uniquepassword"
	name := "New user"

	resp := registerTest(t, gatewayURL, email, password, name)
	require.Empty(t, resp.Errors, "register failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "register returned nil data")

	loginQuery := `
		mutation Login($input: LoginInput!) {
			login(input: $input) {
				userId
				accessToken
				refreshToken
			}
		}
	`

	loginVars := map[string]interface{}{
		"input": map[string]interface{}{
			"email":    email,
			"password": password,
		},
	}

	unverified := executeGraphQLWithToken(t, gatewayURL, loginQuery, loginVars, "")
	require.Len(t, unverified.Errors, 1)
	assert.Equal(t, "FAILED_PRECONDITION", unverified.Errors[0].Extensions["code"])
	verifyRegisteredEmail(t, env, resp)

	resp = executeGraphQLWithToken(t, gatewayURL, loginQuery, loginVars, "")
	require.Empty(t, resp.Errors, "login failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "login returned nil data")

	data, ok := resp.Data.(map[string]interface{})
	require.True(t, ok, "login data has unexpected shape: %v", resp.Data)

	loginData, ok := data["login"].(map[string]interface{})
	require.True(t, ok, "no 'login' field in data: %v", data)

	refreshToken, ok := loginData["refreshToken"].(string)
	require.True(t, ok, "refreshToken missing or not a string: %v", loginData)
	require.NotEmpty(t, refreshToken)

	refreshQuery := `
		mutation RefreshToken($input: RefreshTokenInput!) {
			refreshToken(input: $input) { accessToken refreshToken expiresIn }
		}
	`
	refreshVars := map[string]interface{}{
		"input": map[string]interface{}{"refreshToken": refreshToken},
	}
	resp = executeGraphQLWithToken(t, gatewayURL, refreshQuery, refreshVars, "")
	require.Empty(t, resp.Errors)
	payload := resp.Data.(map[string]interface{})["refreshToken"].(map[string]interface{})
	rotatedRefresh, ok := payload["refreshToken"].(string)
	require.True(t, ok)
	require.NotEmpty(t, rotatedRefresh)
	assert.NotEqual(t, refreshToken, rotatedRefresh)
	assert.NotEmpty(t, payload["accessToken"])
	assert.Equal(t, float64(900), payload["expiresIn"])

	secondRefreshVars := map[string]interface{}{
		"input": map[string]interface{}{"refreshToken": rotatedRefresh},
	}
	resp = executeGraphQLWithToken(t, gatewayURL, refreshQuery, secondRefreshVars, "")
	require.Empty(t, resp.Errors)
	latest := resp.Data.(map[string]interface{})["refreshToken"].(map[string]interface{})
	latestRefresh, ok := latest["refreshToken"].(string)
	require.True(t, ok)
	require.NotEmpty(t, latestRefresh)
	assert.NotEqual(t, rotatedRefresh, latestRefresh)

	logoutQuery := `
		mutation Logout($refreshToken: String!) {
			logout(refreshToken: $refreshToken)
		}
	`

	logoutVars := map[string]interface{}{
		"refreshToken": latestRefresh,
	}

	resp = executeGraphQLWithToken(t, gatewayURL, logoutQuery, logoutVars, "")
	require.Empty(t, resp.Errors, "logout failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "logout returned nil data")

	resp = executeGraphQLWithToken(t, gatewayURL, refreshQuery, refreshVars, "")
	require.Len(t, resp.Errors, 1)
	assert.Equal(t, "UNAUTHORIZED", resp.Errors[0].Extensions["code"])
	resp = executeGraphQLWithToken(t, gatewayURL, refreshQuery, map[string]interface{}{
		"input": map[string]interface{}{"refreshToken": latestRefresh},
	}, "")
	require.Len(t, resp.Errors, 1)
	assert.Equal(t, "UNAUTHORIZED", resp.Errors[0].Extensions["code"])
}

func TestE2E_RegisterAndLoginAndLogout_Error(t *testing.T) {
	env := startAuthGateway(t)
	gatewayURL := env.GatewayURL

	t.Run("RegisterError_EmptyEmail", func(t *testing.T) {
		email := ""
		password := "uniquepassword"
		name := "New user"

		resp := registerTest(t, gatewayURL, email, password, name)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("RegisterError_EmptyPassword", func(t *testing.T) {
		email := "test@test.io"
		password := ""
		name := "New user"

		resp := registerTest(t, gatewayURL, email, password, name)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("RegisterError_EmptyName", func(t *testing.T) {
		email := "test@test.io"
		password := "password1234567"
		name := ""

		resp := registerTest(t, gatewayURL, email, password, name)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("DuplicateRegistrationDoesNotEnqueueAnotherEmail", func(t *testing.T) {
		const email = "test@test.io"
		const password = "password1234567"
		first := verificationID(t, registerTest(t, gatewayURL, email, password, "User"))
		second := verificationID(t, registerTest(t, gatewayURL, email, password, "User"))
		require.NotEqual(t, first, second)

		var count int
		require.NoError(t, env.DB.QueryRowContext(t.Context(), `
			SELECT count(*) FROM auth_outbox WHERE verification_id IN ($1, $2)
		`, first, second).Scan(&count))
		assert.Equal(t, 1, count)
	})

	t.Run("LoginError_WrongPassword", func(t *testing.T) {
		email := "test@testexample.io"
		password := "password1234567"
		name := "CommonUser"

		resp := registerTest(t, gatewayURL, email, password, name)
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		loginQuery := `
		mutation Login($input: LoginInput!) {
			login(input: $input) {
				userId
				accessToken
				refreshToken
			}
		}
	`

		loginVars := map[string]interface{}{
			"input": map[string]interface{}{
				"email":    email,
				"password": "weryhardpassword",
			},
		}

		resp = executeGraphQLWithToken(t, gatewayURL, loginQuery, loginVars, "")
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Authentication required or invalid credentials", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "UNAUTHORIZED", err)
	})

	t.Run("LoginError_EmptyEmail", func(t *testing.T) {
		email := "test2@test.io"
		password := "password1234567"
		name := "CommonUser"

		resp := registerTest(t, gatewayURL, email, password, name)
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		loginQuery := `
		mutation Login($input: LoginInput!) {
			login(input: $input) {
				userId
				accessToken
				refreshToken
			}
		}
	`

		loginVars := map[string]interface{}{
			"input": map[string]interface{}{
				"email":    "",
				"password": "weryhardpassword",
			},
		}

		resp = executeGraphQLWithToken(t, gatewayURL, loginQuery, loginVars, "")
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("LoginError_RateLimit", func(t *testing.T) {
		const query = `mutation($input: LoginInput!) { login(input: $input) { accessToken } }`
		login := func(email string) GraphQLResponse {
			return executeGraphQLWithToken(t, gatewayURL, query, map[string]interface{}{
				"input": map[string]interface{}{"email": email, "password": "wrong-password"},
			}, "")
		}
		for i := 0; i < 5; i++ {
			resp := login("limited-login@example.test")
			require.Len(t, resp.Errors, 1)
			assert.Equal(t, "UNAUTHORIZED", resp.Errors[0].Extensions["code"])
		}
		limited := login("LIMITED-LOGIN@example.test")
		require.Len(t, limited.Errors, 1)
		assert.Equal(t, "RESOURCE_EXHAUSTED", limited.Errors[0].Extensions["code"])
		other := login("different-login@example.test")
		require.Len(t, other.Errors, 1)
		assert.Equal(t, "UNAUTHORIZED", other.Errors[0].Extensions["code"])
	})

	t.Run("LogoutError_InvalidRefreshToken", func(t *testing.T) {
		logoutQuery := `
		mutation Logout($refreshToken: String!) {
			logout(refreshToken: $refreshToken)
		}
	`

		logoutVars := map[string]interface{}{
			"refreshToken": "refreshToken-123-uytt-1",
		}

		resp := executeGraphQLWithToken(t, gatewayURL, logoutQuery, logoutVars, "")
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Authentication required or invalid credentials", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "UNAUTHORIZED", err)
	})
}

func catalogAdminAccessToken(t *testing.T, env e2eGateway) string {
	t.Helper()

	email := "catalog-admin@example.com"
	password := "testpassword123"
	register := registerTest(t, env.GatewayURL, email, password, "Catalog Admin")
	verifyRegisteredEmail(t, env, register)

	result, err := env.DB.Exec(`UPDATE users SET role = $1 WHERE email_lookup = $2`, "admin", helpers.TestUserEmailCodec(t).Lookup(email))
	require.NoError(t, err)
	rows, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, rows)

	query := `mutation Login($input: LoginInput!) {
		login(input: $input) { accessToken }
	}`
	variables := map[string]interface{}{
		"input": map[string]interface{}{"email": email, "password": password},
	}
	login := executeGraphQLWithToken(t, env.GatewayURL, query, variables, "")
	require.Empty(t, login.Errors)
	data, ok := login.Data.(map[string]interface{})
	require.True(t, ok)
	payload, ok := data["login"].(map[string]interface{})
	require.True(t, ok)
	token, ok := payload["accessToken"].(string)
	require.True(t, ok)
	require.NotEmpty(t, token)
	return token
}

func createTestEvent(t *testing.T, gatewayURL, accessToken, title, description, venue, eventDate string, totalSeats int, price int) GraphQLResponse {
	t.Helper()
	createEventQuery := `
		mutation CreateEvent($input: CreateEventInput!) {
			createEvent(input: $input) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`
	createEventVars := map[string]interface{}{
		"input": map[string]interface{}{
			"title":       title,
			"description": description,
			"venue":       venue,
			"eventDate":   eventDate,
			"totalSeats":  totalSeats,
			"priceMinor":  price,
			"currency":    "RUB",
		},
	}
	resp := executeGraphQLWithToken(t, gatewayURL, createEventQuery, createEventVars, accessToken)
	return resp
}

func requireHealthStatus(t *testing.T, gatewayURL, path string, want int) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, gatewayURL+path, nil)
		if err != nil {
			return false
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == want
	}, 10*time.Second, 100*time.Millisecond, "%s should return %d", path, want)
}

func TestE2E_BookingFlow(t *testing.T) {
	db, backendEnv := startE2EStorage(t)
	identity := helpers.NewTestKafkaTLS(t)
	broker := helpers.StartTestKafka(t, identity, kafkaevent.CatalogEventsTopic, kafkaevent.BookingInventoryTopic, kafkaevent.AuthEmailTopic)
	publishMalformedInventory(t, broker, identity.Config)
	kafkaEnv := e2eKafkaEnv(broker, identity)
	authAddr := startE2EAuth(t, backendEnv, kafkaEnv)
	catalogAddr := startE2ECatalog(t, backendEnv, kafkaEnv)
	bookingAddr, stopBooking := startE2EProcess(t, "booking", "services/booking/cmd", "BOOKING_GRPC_PORT", slices.Concat(backendEnv, kafkaEnv))
	env := e2eGateway{DB: db, GatewayURL: startE2EGateway(t, authAddr, catalogAddr, bookingAddr)}
	requireHealthStatus(t, env.GatewayURL, "/livez", http.StatusNoContent)
	requireHealthStatus(t, env.GatewayURL, "/readyz", http.StatusNoContent)
	adminToken := catalogAdminAccessToken(t, env)
	buyer := registerAndLoginHTTP(t, env, "booking-buyer@example.com", "testpassword123", "Buyer")
	buyerToken := buyer["accessToken"].(string)

	created := createTestEvent(t, env.GatewayURL, adminToken,
		"Booking E2E", "Book your seat", "Hall", time.Now().Add(time.Hour).Format(time.RFC3339), 2, 1500)
	require.Empty(t, created.Errors)
	event := created.Data.(map[string]interface{})["createEvent"].(map[string]interface{})
	eventID := event["id"].(string)
	assert.Equal(t, float64(0), event["availableSeats"])

	execute := func(query string, variables map[string]interface{}, token string) map[string]interface{} {
		t.Helper()
		resp := executeGraphQLWithToken(t, env.GatewayURL, query, variables, token)
		require.Empty(t, resp.Errors, "GraphQL query %s", query)
		require.NotNil(t, resp.Data)
		return resp.Data.(map[string]interface{})
	}
	awaitInventory := func(total, available, held, sold int64) {
		t.Helper()
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			var version, totalSeats, availableSeats, heldSeats, soldSeats int64
			err := env.DB.QueryRowContext(t.Context(), `
				SELECT inventory_version, total_seats, available_seats, held_seats, sold_seats
				  FROM events WHERE id = $1
			`, eventID).Scan(&version, &totalSeats, &availableSeats, &heldSeats, &soldSeats)
			if assert.NoError(check, err) {
				assert.Positive(check, version)
				assert.Equal(check, []int64{total, available, held, sold},
					[]int64{totalSeats, availableSeats, heldSeats, soldSeats})
			}
		}, 30*time.Second, 200*time.Millisecond)
	}
	awaitInventory(2, 2, 0, 0)

	var quarantined int
	require.NoError(t, env.DB.QueryRowContext(t.Context(), `
		SELECT count(*) FROM kafka_quarantine
		WHERE consumer_group = 'catalog-inventory' AND topic = 'booking.inventory.v1'
		  AND message_offset = 0 AND payload = $1
	`, []byte("malformed")).Scan(&quarantined))
	assert.Equal(t, 1, quarantined)

	published := execute(`mutation($id: ID!, $version: Int64!) {
		publishEvent(id: $id, expectedVersion: $version)
	}`, map[string]interface{}{"id": eventID, "version": event["version"]}, adminToken)
	assert.Equal(t, float64(2), published["publishEvent"])

	addSeats := `mutation($input: AddEventSeatsInput!) { addEventSeats(input: $input) }`
	addInput := map[string]interface{}{"input": map[string]interface{}{
		"eventId": eventID, "quantity": 1, "operationId": uuid.NewString(),
	}}
	forbidden := executeGraphQLWithToken(t, env.GatewayURL, addSeats, addInput, buyerToken)
	require.Len(t, forbidden.Errors, 1)
	assert.Equal(t, "FORBIDDEN", forbidden.Errors[0].Extensions["code"])
	added := execute(addSeats, addInput, adminToken)
	assert.Equal(t, added, execute(addSeats, addInput, adminToken))
	awaitInventory(3, 3, 0, 0)

	eventVars := map[string]interface{}{"id": eventID}
	seatsQuery := `query($id: ID!, $after: Int64, $size: Int) {
		eventSeats(eventId: $id, afterSeatNumber: $after, pageSize: $size) {
			seats { seatNumber status }
			nextAfterSeatNumber
		}
	}`
	seatPage := func(vars map[string]interface{}) map[string]interface{} {
		t.Helper()
		return execute(seatsQuery, vars, "")["eventSeats"].(map[string]interface{})
	}
	firstPage := seatPage(map[string]interface{}{"id": eventID, "size": 2})
	require.Len(t, firstPage["seats"], 2)
	require.Equal(t, float64(2), firstPage["nextAfterSeatNumber"])
	lastPage := seatPage(map[string]interface{}{"id": eventID, "after": firstPage["nextAfterSeatNumber"], "size": 2})
	assert.Equal(t, []interface{}{map[string]interface{}{"seatNumber": float64(3), "status": "AVAILABLE"}}, lastPage["seats"])
	assert.Nil(t, lastPage["nextAfterSeatNumber"])
	emptyPage := seatPage(map[string]interface{}{"id": eventID, "after": 3, "size": 2})
	require.Empty(t, emptyPage["seats"])
	assert.Nil(t, emptyPage["nextAfterSeatNumber"])

	seats := seatPage(eventVars)["seats"].([]interface{})
	require.Len(t, seats, 3)
	assert.Equal(t, map[string]interface{}{"seatNumber": float64(3), "status": "AVAILABLE"}, seats[2])

	createBooking := `mutation($input: CreateBookingInput!) {
		createBooking(input: $input) { id status totalAmountMinor seatNumbers }
	}`
	hold := func(seat int) map[string]interface{} {
		t.Helper()
		variables := map[string]interface{}{"input": map[string]interface{}{
			"eventId": eventID, "seatNumbers": []int{seat}, "idempotencyKey": uuid.NewString(),
		}}
		booking := execute(createBooking, variables, buyerToken)["createBooking"].(map[string]interface{})
		assert.Equal(t, booking, execute(createBooking, variables, buyerToken)["createBooking"])
		assert.Equal(t, "HELD", booking["status"])
		assert.Equal(t, float64(1500), booking["totalAmountMinor"])
		assert.Equal(t, []interface{}{float64(seat)}, booking["seatNumbers"])
		return map[string]interface{}{"id": booking["id"]}
	}

	firstBooking := hold(1)
	bookingQuery := `query($id: ID!) { booking(id: $id) { status } }`
	assert.Equal(t, map[string]interface{}{"status": "HELD"}, execute(bookingQuery, firstBooking, buyerToken)["booking"])
	otherUser := executeGraphQLWithToken(t, env.GatewayURL, bookingQuery, firstBooking, adminToken)
	require.Len(t, otherUser.Errors, 1)
	assert.Equal(t, "NOT_FOUND", otherUser.Errors[0].Extensions["code"])
	awaitInventory(3, 2, 1, 0)

	confirmed := execute(`mutation($id: ID!) { confirmBooking(id: $id) { status } }`, firstBooking, buyerToken)
	assert.Equal(t, map[string]interface{}{"status": "CONFIRMED"}, confirmed["confirmBooking"])
	awaitInventory(3, 2, 0, 1)

	secondBooking := hold(3)
	awaitInventory(3, 1, 1, 1)
	cancelled := execute(`mutation($id: ID!) { cancelBooking(id: $id) { status } }`, secondBooking, buyerToken)
	assert.Equal(t, map[string]interface{}{"status": "CANCELLED"}, cancelled["cancelBooking"])
	awaitInventory(3, 2, 0, 1)

	seats = seatPage(eventVars)["seats"].([]interface{})
	require.Len(t, seats, 3)
	assert.Equal(t, map[string]interface{}{"seatNumber": float64(1), "status": "SOLD"}, seats[0])
	assert.Equal(t, map[string]interface{}{"seatNumber": float64(3), "status": "AVAILABLE"}, seats[2])
	projected := execute(`query($id: ID!) { getEvent(id: $id) { availableSeats inventoryReady } }`, eventVars, "")
	assert.Equal(t, map[string]interface{}{"availableSeats": float64(2), "inventoryReady": true}, projected["getEvent"])

	t.Run("RevokeSessionAcrossServices", func(t *testing.T) {
		first, err := jwtTokens.ValidateAccessToken(buyerToken, e2eJWTSecret)
		require.NoError(t, err)
		login := executeGraphQLWithToken(t, env.GatewayURL,
			`mutation($input: LoginInput!) { login(input: $input) { accessToken } }`,
			map[string]interface{}{
				"input": map[string]interface{}{"email": "booking-buyer@example.com", "password": "testpassword123"},
			}, "")
		require.Empty(t, login.Errors)
		secondToken := login.Data.(map[string]interface{})["login"].(map[string]interface{})["accessToken"].(string)
		sessions := executeGraphQLWithToken(t, env.GatewayURL,
			`query { listSessions { sessionId } }`, nil, secondToken)
		require.Empty(t, sessions.Errors)
		assert.Len(t, sessions.Data.(map[string]interface{})["listSessions"], 2)

		revokeQuery := `mutation($id: ID!) { revokeSession(id: $id) }`
		for _, token := range []string{adminToken, secondToken} {
			revoked := executeGraphQLWithToken(t, env.GatewayURL, revokeQuery,
				map[string]interface{}{"id": first.SessionID}, token)
			require.Empty(t, revoked.Errors)
			assert.Equal(t, true, revoked.Data.(map[string]interface{})["revokeSession"])
			if token == adminToken {
				stillOwner := executeGraphQLWithToken(t, env.GatewayURL, bookingQuery, firstBooking, buyerToken)
				require.Empty(t, stillOwner.Errors, "another account must not revoke the buyer's session")
			}
		}

		for _, tc := range []struct {
			query string
			vars  map[string]interface{}
		}{
			{`query { getMe { userId } }`, nil},
			{bookingQuery, firstBooking},
			{`mutation($id: ID!) { publishEvent(id: $id, expectedVersion: 1) }`, eventVars},
		} {
			resp := executeGraphQLWithToken(t, env.GatewayURL, tc.query, tc.vars, buyerToken)
			require.Len(t, resp.Errors, 1, tc.query)
			assert.Equal(t, "UNAUTHORIZED", resp.Errors[0].Extensions["code"], tc.query)
		}

		originalRefresh := buyer["refreshToken"].(string)
		refresh := executeGraphQLWithToken(t, env.GatewayURL,
			`mutation($input: RefreshTokenInput!) { refreshToken(input: $input) { accessToken } }`,
			map[string]interface{}{"input": map[string]interface{}{"refreshToken": originalRefresh}}, "")
		require.Len(t, refresh.Errors, 1)
		assert.Equal(t, "UNAUTHORIZED", refresh.Errors[0].Extensions["code"])

		remaining := executeGraphQLWithToken(t, env.GatewayURL, bookingQuery, firstBooking, secondToken)
		require.Empty(t, remaining.Errors)
	})

	t.Run("Readiness reflects Booking availability", func(t *testing.T) {
		stopBooking()
		requireHealthStatus(t, env.GatewayURL, "/readyz", http.StatusServiceUnavailable)
		requireHealthStatus(t, env.GatewayURL, "/livez", http.StatusNoContent)
	})
}

func TestE2E_CreateAndUpdateAndDeleteEvent_Success(t *testing.T) {
	env := startCatalogGateway(t)
	accessToken := catalogAdminAccessToken(t, env)

	title := "Test Event"
	description := "Description"
	venue := "New-York"
	eventDate := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	totalSeats := 500
	price := 1599

	resp := createTestEvent(t, env.GatewayURL, accessToken, title, description, venue, eventDate, totalSeats, price)
	require.Empty(t, resp.Errors, "createEvent failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "createEvent returned nil data")

	data, ok := resp.Data.(map[string]interface{})
	require.True(t, ok, "createEvent data has unexpected shape: %v", resp.Data)

	createEventData, ok := data["createEvent"].(map[string]interface{})
	require.True(t, ok, "no 'createEvent' field in data: %v", data)

	createID, ok := createEventData["id"].(string)
	require.True(t, ok, "id missing or not a string: %v", createEventData)
	assert.NotEmpty(t, createID)
	createTitle, ok := createEventData["title"].(string)
	require.True(t, ok, "title missing or not a string: %v", createEventData)
	createDescription, ok := createEventData["description"].(string)
	require.True(t, ok, "description missing or not a string: %v", createEventData)
	createVenue, ok := createEventData["venue"].(string)
	require.True(t, ok, "venue missing or not a string: %v", createEventData)
	createEventDate, ok := createEventData["eventDate"].(string)
	require.True(t, ok, "eventDate missing or not a string: %v", createEventData)
	createTotalSeats, ok := createEventData["totalSeats"].(float64)
	require.True(t, ok, "totalSeats missing or not a float64: %v", createEventData)
	createAvailableSeats, ok := createEventData["availableSeats"].(float64)
	require.True(t, ok, "availableSeats missing or not a float64: %v", createEventData)
	createPrice, ok := createEventData["priceMinor"].(float64)
	require.True(t, ok, "price missing or not a float64: %v", createEventData)

	assert.Equal(t, title, createTitle)
	assert.Equal(t, description, createDescription)
	assert.Equal(t, venue, createVenue)
	assert.Equal(t, eventDate, createEventDate)
	assert.Equal(t, 0, int(createTotalSeats))
	assert.Equal(t, 0, int(createAvailableSeats))
	assert.Equal(t, float64(price), createPrice)
	assert.Equal(t, "RUB", createEventData["currency"])
	assert.Equal(t, float64(1), createEventData["version"])

	updateEventQuery := `
		mutation UpdateEvent($id: ID!, $input: UpdateEventInput!) {
			updateEvent(id: $id, input: $input) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

	updateEventVars := map[string]interface{}{
		"id": createID,
		"input": map[string]interface{}{
			"title":           "New incredible show.....",
			"priceMinor":      12000,
			"expectedVersion": 1,
			"updateMask":      []string{"title", "priceMinor"},
		},
	}

	resp = executeGraphQLWithToken(t, env.GatewayURL, updateEventQuery, updateEventVars, accessToken)
	require.Empty(t, resp.Errors, "updateEvent failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "updateEvent returned nil data")

	data, ok = resp.Data.(map[string]interface{})
	require.True(t, ok, "updateEvent data has unexpected shape: %v", resp.Data)

	updateEventData, ok := data["updateEvent"].(map[string]interface{})
	require.True(t, ok, "no 'updateEvent' field in data: %v", data)

	updateID, ok := updateEventData["id"].(string)
	require.True(t, ok, "id missing or not a string: %v", updateEventData)
	assert.NotEmpty(t, updateID)
	updateTitle, ok := updateEventData["title"].(string)
	require.True(t, ok, "title missing or not a string: %v", updateEventData)
	updateDescription, ok := updateEventData["description"].(string)
	require.True(t, ok, "description missing or not a string: %v", updateEventData)
	updateVenue, ok := updateEventData["venue"].(string)
	require.True(t, ok, "venue missing or not a string: %v", updateEventData)
	updateEventDate, ok := updateEventData["eventDate"].(string)
	require.True(t, ok, "eventDate missing or not a string: %v", updateEventData)
	updateTotalSeats, ok := updateEventData["totalSeats"].(float64)
	require.True(t, ok, "totalSeats missing or not a float64: %v", updateEventData)
	updateAvailableSeats, ok := updateEventData["availableSeats"].(float64)
	require.True(t, ok, "availableSeats missing or not a float64: %v", updateEventData)
	updatePrice, ok := updateEventData["priceMinor"].(float64)
	require.True(t, ok, "price missing or not a float64: %v", updateEventData)

	assert.Equal(t, "New incredible show.....", updateTitle)
	assert.Equal(t, description, updateDescription)
	assert.Equal(t, venue, updateVenue)
	assert.Equal(t, eventDate, updateEventDate)
	assert.Equal(t, 0, int(updateTotalSeats))
	assert.Equal(t, 0, int(updateAvailableSeats))
	assert.Equal(t, float64(12000), updatePrice)
	assert.Equal(t, float64(2), updateEventData["version"])

	deleteEventQuery := `
		mutation DeleteEvent($id: ID!, $expectedVersion: Int64!) {
			deleteEvent(id: $id, expectedVersion: $expectedVersion)
		}
	`

	deleteEventVars := map[string]interface{}{
		"id":              createID,
		"expectedVersion": 1,
	}

	resp = executeGraphQLWithToken(t, env.GatewayURL, deleteEventQuery, deleteEventVars, accessToken)
	require.Len(t, resp.Errors, 1)
	assert.Equal(t, "CONFLICT", resp.Errors[0].Extensions["code"])

	deleteEventVars["expectedVersion"] = 2
	resp = executeGraphQLWithToken(t, env.GatewayURL, deleteEventQuery, deleteEventVars, accessToken)
	require.Empty(t, resp.Errors, "deleteEvent failed: %+v", resp.Errors)
	require.NotNil(t, resp.Data, "deleteEvent returned nil data")

	data, ok = resp.Data.(map[string]interface{})
	require.True(t, ok, "deleteEvent data has unexpected shape: %v", resp.Data)

	deleteEventData, ok := data["deleteEvent"].(bool)
	require.True(t, ok, "no 'deleteEvent' field in data: %v", data)
	require.True(t, deleteEventData, "deleteEventData must be true: %v", data)

	getEventQuery := `
		query GetDeletedEvent($id: ID!) {
			managedEvent(id: $id) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

	getEventVars := map[string]interface{}{
		"id": createID,
	}

	resp = executeGraphQLWithToken(t, env.GatewayURL, getEventQuery, getEventVars, accessToken)
	require.NotEmpty(t, resp.Errors, "getEvent must failed")
	require.Nil(t, resp.Data, "getEvent must returned nil data")

	assert.Equal(t, "Resource not found", resp.Errors[0].Message)
	err, ok := resp.Errors[0].Extensions["code"].(string)
	require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
	assert.Equal(t, "NOT_FOUND", err)
}

func TestE2E_CreateAndUpdateAndDeleteEvent_Error(t *testing.T) {
	env := startCatalogGateway(t)
	accessToken := catalogAdminAccessToken(t, env)

	t.Run("CreateEventError_EmptyTitle", func(t *testing.T) {
		title := ""
		description := "Description"
		venue := "New-York"
		eventDate := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
		totalSeats := 500
		price := 1599

		resp := createTestEvent(t, env.GatewayURL, accessToken, title, description, venue, eventDate, totalSeats, price)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("CreateEventError_NotUniqueTitle", func(t *testing.T) {
		title := "title1"
		description := "Description"
		venue := "New-York"
		eventDate := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
		totalSeats := 500
		price := 1599

		resp := createTestEvent(t, env.GatewayURL, accessToken, title, description, venue, eventDate, totalSeats, price)
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		resp = createTestEvent(t, env.GatewayURL, accessToken, title, description, venue, eventDate, totalSeats, price)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "The operation conflicts with current state", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "CONFLICT", err)
	})

	t.Run("UpdateEventError_InvalidFieldNameInFieldMask", func(t *testing.T) {
		title := "New Title"
		description := "Description"
		venue := "New-York"
		eventDate := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
		totalSeats := 500
		price := 1599

		resp := createTestEvent(t, env.GatewayURL, accessToken, title, description, venue, eventDate, totalSeats, price)
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		data, ok := resp.Data.(map[string]interface{})
		require.True(t, ok, "createEvent data has unexpected shape: %v", resp.Data)

		createEventData, ok := data["createEvent"].(map[string]interface{})
		require.True(t, ok, "no 'createEvent' field in data: %v", data)

		createID, ok := createEventData["id"].(string)
		require.True(t, ok, "id missing or not a string: %v", createEventData)
		assert.NotEmpty(t, createID)

		updateEventQuery := `
		mutation UpdateEvent($id: ID!, $input: UpdateEventInput!) {
			updateEvent(id: $id, input: $input) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

		updateEventVars := map[string]interface{}{
			"id": createID,
			"input": map[string]interface{}{
				"title":           "New incredible show.....",
				"priceMinor":      12000,
				"expectedVersion": 1,
				"updateMask":      []string{"title", "totalSeats", "priceMinor"},
			},
		}

		resp = executeGraphQLWithToken(t, env.GatewayURL, updateEventQuery, updateEventVars, accessToken)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "totalSeats is not a valid EventField", resp.Errors[0].Message)
	})

	t.Run("UpdateEventError_InvalidEventID", func(t *testing.T) {
		updateEventQuery := `
		mutation UpdateEvent($id: ID!, $input: UpdateEventInput!) {
			updateEvent(id: $id, input: $input) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

		updateEventVars := map[string]interface{}{
			"id": "id-1234-uufd-5",
			"input": map[string]interface{}{
				"title":           "New incredible show.....",
				"priceMinor":      12000,
				"expectedVersion": 1,
				"updateMask":      []string{"title", "priceMinor"},
			},
		}

		resp := executeGraphQLWithToken(t, env.GatewayURL, updateEventQuery, updateEventVars, accessToken)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})

	t.Run("DeleteEventError_EventNotFound", func(t *testing.T) {
		deleteEventQuery := `
		mutation DeleteEvent($id: ID!, $expectedVersion: Int64!) {
			deleteEvent(id: $id, expectedVersion: $expectedVersion)
		}
	`

		deleteEventVars := map[string]interface{}{
			"id":              uuid.New().String(),
			"expectedVersion": 1,
		}

		resp := executeGraphQLWithToken(t, env.GatewayURL, deleteEventQuery, deleteEventVars, accessToken)
		require.NotEmpty(t, resp.Errors)
		require.Nil(t, resp.Data)

		assert.Equal(t, "Resource not found", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "NOT_FOUND", err)
	})

	t.Run("RoleDowngradeRejectsExistingAdminToken", func(t *testing.T) {
		result, err := env.DB.ExecContext(t.Context(), "UPDATE users SET role = 'user' WHERE email_lookup = $1", helpers.TestUserEmailCodec(t).Lookup("catalog-admin@example.com"))
		require.NoError(t, err)
		rows, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, rows)

		resp := createTestEvent(t, env.GatewayURL, accessToken, "After downgrade", "Description",
			"Hall", time.Now().Add(time.Hour).Format(time.RFC3339), 2, 1500)
		require.Len(t, resp.Errors, 1)
		assert.Nil(t, resp.Data)
		assert.Equal(t, "Access denied", resp.Errors[0].Message)
		assert.Equal(t, map[string]interface{}{"code": "FORBIDDEN"}, resp.Errors[0].Extensions)
	})
}

func publishEmptyTestEvent(t *testing.T, env e2eGateway, token, id string) {
	t.Helper()
	// These catalog-only tests simulate Booking's initial empty inventory snapshot.
	result, err := env.DB.ExecContext(t.Context(), `UPDATE events SET inventory_version = 1 WHERE id = $1 AND status = 'DRAFT'`, id)
	require.NoError(t, err)
	rows, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), rows)

	resp := executeGraphQLWithToken(t, env.GatewayURL, `mutation($id: ID!) {
		publishEvent(id: $id, expectedVersion: 1)
	}`, map[string]interface{}{"id": id}, token)
	require.Empty(t, resp.Errors)
	require.Equal(t, float64(2), resp.Data.(map[string]interface{})["publishEvent"])
}

func TestE2E_GetEventAndListEvents_Success(t *testing.T) {
	env := startCatalogGateway(t)
	accessToken := catalogAdminAccessToken(t, env)

	createdEvents := make(map[string]struct {
		title       string
		description string
		venue       string
		eventDate   string
		price       int
	})

	var eventID string
	numberOfEvents := 10
	citys := []string{"London", "Berlin", "Gamburg", "Paris", "Thimphu", "Hon kong", "Tokyo", "Osaka", "Madrid", "Los-Angeles"}
	getEventNumber := 5
	title := "New Title"
	description := "Description"
	eventDate := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	basePrice := 1599

	for i := 0; i < numberOfEvents; i++ {
		resp := createTestEvent(t, env.GatewayURL, accessToken, title+strconv.Itoa(i), description, citys[i], eventDate, 0, basePrice+i*300)
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		data, ok := resp.Data.(map[string]interface{})
		require.True(t, ok, "createEvent data has unexpected shape: %v", resp.Data)

		createEventData, ok := data["createEvent"].(map[string]interface{})
		require.True(t, ok, "no 'createEvent' field in data: %v", data)

		id, ok := createEventData["id"].(string)
		require.True(t, ok, "id missing or not a string: %v", createEventData)
		publishEmptyTestEvent(t, env, accessToken, id)

		createdEvents[id] = struct {
			title       string
			description string
			venue       string
			eventDate   string
			price       int
		}{
			title:       title + strconv.Itoa(i),
			description: description,
			venue:       citys[i],
			eventDate:   eventDate,
			price:       basePrice + i*300,
		}

		if i == getEventNumber {
			eventID = id
		}
	}

	getEventQuery := `
		query GetEvent($id: ID!) {
			getEvent(id: $id) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

	getEventVars := map[string]interface{}{
		"id": eventID,
	}

	resp := executeGraphQLWithToken(t, env.GatewayURL, getEventQuery, getEventVars, "")
	require.Empty(t, resp.Errors, "getEvent failed: %v", resp.Errors)
	require.NotNil(t, resp.Data, "getEvent returned nil data: %v", resp.Data)

	data, ok := resp.Data.(map[string]interface{})
	require.True(t, ok, "getEvent data has unexpected shape: %v", resp.Data)

	getEventData, ok := data["getEvent"].(map[string]interface{})
	require.True(t, ok, "no 'getEvent' field in data: %v", data)

	getID, ok := getEventData["id"].(string)
	require.True(t, ok, "id missing or not a string: %v", getEventData)
	getTitle, ok := getEventData["title"].(string)
	require.True(t, ok, "title missing or not a string: %v", getEventData)
	getDescription, ok := getEventData["description"].(string)
	require.True(t, ok, "description missing or not a string: %v", getEventData)
	getVenue, ok := getEventData["venue"].(string)
	require.True(t, ok, "venue missing or not a string: %v", getEventData)
	getEventDate, ok := getEventData["eventDate"].(string)
	require.True(t, ok, "eventDate missing or not a string: %v", getEventData)
	getTotalSeats, ok := getEventData["totalSeats"].(float64)
	require.True(t, ok, "totalSeats missing or not a float64: %v", getEventData)
	getAvailableSeats, ok := getEventData["availableSeats"].(float64)
	require.True(t, ok, "availableSeats missing or not a float64: %v", getEventData)
	getPrice, ok := getEventData["priceMinor"].(float64)
	require.True(t, ok, "price missing or not a float64: %v", getEventData)

	assert.Equal(t, eventID, getID)
	assert.Equal(t, title+strconv.Itoa(getEventNumber), getTitle)
	assert.Equal(t, description, getDescription)
	assert.Equal(t, citys[getEventNumber], getVenue)
	assert.Equal(t, eventDate, getEventDate)
	assert.Equal(t, 0, int(getTotalSeats))
	assert.Equal(t, 0, int(getAvailableSeats))
	expectedPrice := basePrice + getEventNumber*300
	assert.Equal(t, float64(expectedPrice), getPrice)

	listEventsQuery := `
		query ListEvents($input: ListEventsInput!) {
			listEvents(input: $input) {
				events{
					id
    				title
    				description
    				venue
    				eventDate
    				totalSeats
    				availableSeats
				priceMinor
				currency
				version
				}
    			totalCount
    			page
    			pageSize
			}
		}
	`

	page := 1
	pageSize := 20
	listEventsVars := map[string]interface{}{
		"input": map[string]interface{}{
			"page":        page,
			"pageSize":    pageSize,
			"searchQuery": "",
		},
	}

	resp = executeGraphQLWithToken(t, env.GatewayURL, listEventsQuery, listEventsVars, "")
	require.Empty(t, resp.Errors, "listEvents failed: %v", resp.Errors)
	require.NotNil(t, resp.Data, "listEvents returned nil data: %v", resp.Data)

	data, ok = resp.Data.(map[string]interface{})
	require.True(t, ok, "listEvents data has unexpected shape: %v", resp.Data)

	listEventsData, ok := data["listEvents"].(map[string]interface{})
	require.True(t, ok, "no 'listEvents' field in data: %v", data)

	listEventTotalCount, ok := listEventsData["totalCount"].(float64)
	require.True(t, ok, "no 'totalCount' field in listEventsData: %v", listEventsData)
	assert.Equal(t, numberOfEvents, int(listEventTotalCount))

	listEventPage, ok := listEventsData["page"].(float64)
	require.True(t, ok, "no 'page' field in listEventsData: %v", listEventsData)
	assert.Equal(t, page, int(listEventPage))

	listEventPageSize, ok := listEventsData["pageSize"].(float64)
	require.True(t, ok, "no 'pageSize' field in listEventsData: %v", listEventsData)
	assert.Equal(t, pageSize, int(listEventPageSize))

	eventsRaw, ok := listEventsData["events"].([]interface{})
	require.True(t, ok, "no 'events' field in listEventsData: %v", listEventsData)

	eventsByID := make(map[string]map[string]interface{})
	for _, eventRaw := range eventsRaw {
		event := eventRaw.(map[string]interface{})
		id := event["id"].(string)
		eventsByID[id] = event
	}

	assert.Equal(t, numberOfEvents, len(eventsByID))
	for id, expected := range createdEvents {
		event, exists := eventsByID[id]
		require.True(t, exists, "event with id %s not found in list", id)

		assert.Equal(t, expected.title, event["title"])
		assert.Equal(t, expected.description, event["description"])
		assert.Equal(t, expected.venue, event["venue"])
		assert.Equal(t, expected.eventDate, event["eventDate"])
		assert.Equal(t, float64(0), event["totalSeats"])
		assert.Equal(t, float64(expected.price), event["priceMinor"])
	}
}

func TestE2E_GetEventAndListEvents_Error(t *testing.T) {
	env := startCatalogGateway(t)

	t.Run("GetEventError_InvalidID", func(t *testing.T) {
		getEventQuery := `
		query GetEvent($id: ID!) {
			getEvent(id: $id) {
				id
    			title
    			description
    			venue
    			eventDate
    			totalSeats
    			availableSeats
			priceMinor
			currency
			version
			}
		}
	`

		getEventVars := map[string]interface{}{
			"id": uuid.New().String(),
		}

		resp := executeGraphQLWithToken(t, env.GatewayURL, getEventQuery, getEventVars, "")
		require.NotEmpty(t, resp.Errors, "getEvent must failed: %v", resp.Errors)
		require.Nil(t, resp.Data, "getEvent must returned nil data: %v", resp.Data)

		assert.Equal(t, "Resource not found", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "NOT_FOUND", err)
	})

	t.Run("ListEventsError_PageSizeFormat", func(t *testing.T) {
		listEventsQuery := `
		query ListEvents($input: ListEventsInput!) {
			listEvents(input: $input) {
				events{
					id
    				title
    				description
    				venue
    				eventDate
    				totalSeats
    				availableSeats
				priceMinor
				currency
				version
				}
    			totalCount
    			page
    			pageSize
			}
		}
	`

		page := 1
		pageSize := 120
		listEventsVars := map[string]interface{}{
			"input": map[string]interface{}{
				"page":        page,
				"pageSize":    pageSize,
				"searchQuery": "",
			},
		}

		resp := executeGraphQLWithToken(t, env.GatewayURL, listEventsQuery, listEventsVars, "")
		require.NotEmpty(t, resp.Errors, "listEvents must failed: %v", resp.Errors)
		require.Nil(t, resp.Data, "listEvents must returned nil data: %v", resp.Data)

		assert.Equal(t, "Invalid request", resp.Errors[0].Message)
		err, ok := resp.Errors[0].Extensions["code"].(string)
		require.True(t, ok, "no 'code' field in Extensions: %v", resp.Errors[0].Extensions)
		assert.Equal(t, "BAD_REQUEST", err)
	})
}

func TestE2E_ListEvents_Pagination(t *testing.T) {
	env := startCatalogGateway(t)
	accessToken := catalogAdminAccessToken(t, env)

	numberOfEvents := 5
	eventIDs := make([]string, 0, numberOfEvents)
	for i := 0; i < numberOfEvents; i++ {
		resp := createTestEvent(t, env.GatewayURL, accessToken, "Pagination Event "+strconv.Itoa(i), "Description", "City"+strconv.Itoa(i), time.Now().UTC().Add(24*time.Hour).Format(time.RFC3339), 0, 1599+i*100)
		require.Empty(t, resp.Errors)
		data, ok := resp.Data.(map[string]interface{})
		require.True(t, ok)
		createEventData, ok := data["createEvent"].(map[string]interface{})
		require.True(t, ok)
		id, ok := createEventData["id"].(string)
		require.True(t, ok)
		require.NotEmpty(t, id)
		publishEmptyTestEvent(t, env, accessToken, id)

		eventIDs = append(eventIDs, id)
	}

	listEventsQuery := `
		query ListEvents($input: ListEventsInput!) {
			listEvents(input: $input) {
				events {
					id
					title
				}
				totalCount
				page
				pageSize
			}
		}
	`

	t.Run("Page1", func(t *testing.T) {
		resp := executeGraphQLWithToken(t, env.GatewayURL, listEventsQuery, map[string]interface{}{
			"input": map[string]interface{}{
				"page":        1,
				"pageSize":    2,
				"searchQuery": "",
			},
		}, "")
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		data := resp.Data.(map[string]interface{})
		listData := data["listEvents"].(map[string]interface{})
		assert.Equal(t, float64(numberOfEvents), listData["totalCount"])
		assert.Equal(t, float64(1), listData["page"])
		assert.Equal(t, float64(2), listData["pageSize"])

		events := listData["events"].([]interface{})
		assert.Len(t, events, 2)
	})

	t.Run("Page2", func(t *testing.T) {
		resp := executeGraphQLWithToken(t, env.GatewayURL, listEventsQuery, map[string]interface{}{
			"input": map[string]interface{}{
				"page":        2,
				"pageSize":    2,
				"searchQuery": "",
			},
		}, "")
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		data := resp.Data.(map[string]interface{})
		listData := data["listEvents"].(map[string]interface{})
		assert.Equal(t, float64(numberOfEvents), listData["totalCount"])
		assert.Equal(t, float64(2), listData["page"])

		events := listData["events"].([]interface{})
		assert.Len(t, events, 2)
	})

	t.Run("Page3_Last", func(t *testing.T) {
		resp := executeGraphQLWithToken(t, env.GatewayURL, listEventsQuery, map[string]interface{}{
			"input": map[string]interface{}{
				"page":        3,
				"pageSize":    2,
				"searchQuery": "",
			},
		}, "")
		require.Empty(t, resp.Errors)
		require.NotNil(t, resp.Data)

		data := resp.Data.(map[string]interface{})
		listData := data["listEvents"].(map[string]interface{})

		events := listData["events"].([]interface{})
		assert.Len(t, events, 1)
	})
}

func TestE2E_GetMe(t *testing.T) {
	env := startAuthGateway(t)
	gatewayURL := env.GatewayURL

	query := `query { getMe { userId email name role createdAt } }`

	t.Run("Success", func(t *testing.T) {
		email := "getme@example.com"
		name := "GetMe User"
		payload := registerAndLoginHTTP(t, env, email, "testpassword123", name)
		accessToken := payload["accessToken"].(string)

		resp := executeGraphQLWithToken(t, gatewayURL, query, nil, accessToken)
		require.Empty(t, resp.Errors)
		data, ok := resp.Data.(map[string]interface{})
		require.True(t, ok)
		profile, ok := data["getMe"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, payload["userId"], profile["userId"])
		assert.Equal(t, email, profile["email"])
		assert.Equal(t, name, profile["name"])
		assert.Equal(t, "user", profile["role"])
		createdAt, ok := profile["createdAt"].(string)
		require.True(t, ok)
		_, err := time.Parse(time.RFC3339, createdAt)
		require.NoError(t, err)
	})

	t.Run("WithoutAccessToken", func(t *testing.T) {
		resp := executeGraphQLWithToken(t, gatewayURL, query, nil, "")
		require.Len(t, resp.Errors, 1)
		assert.Equal(t, "UNAUTHORIZED", resp.Errors[0].Extensions["code"])
		assert.Equal(t, "Authentication required or invalid credentials", resp.Errors[0].Message)
		assert.Nil(t, resp.Data)
	})

	t.Run("ListAndRevokeCurrentSession", func(t *testing.T) {
		payload := registerAndLoginHTTP(t, env, "sessions@example.com", "testpassword123", "Sessions User")
		accessToken := payload["accessToken"].(string)
		refreshToken := payload["refreshToken"].(string)

		sessionQuery := `query { listSessions { sessionId createdAtUnixMs } }`
		list := executeGraphQLWithToken(t, gatewayURL, sessionQuery, nil, accessToken)
		require.Empty(t, list.Errors)
		sessions := list.Data.(map[string]interface{})["listSessions"].([]interface{})
		require.Len(t, sessions, 1)
		sessionID := sessions[0].(map[string]interface{})["sessionId"].(string)
		require.NotEmpty(t, sessionID)

		revoked := executeGraphQLWithToken(t, gatewayURL,
			`mutation($id: ID!) { revokeSession(id: $id) }`, map[string]interface{}{"id": sessionID}, accessToken)
		require.Empty(t, revoked.Errors)
		assert.Equal(t, true, revoked.Data.(map[string]interface{})["revokeSession"])
		profile := executeGraphQLWithToken(t, gatewayURL, query, nil, accessToken)
		require.Len(t, profile.Errors, 1)
		assert.Equal(t, map[string]interface{}{"code": "UNAUTHORIZED"}, profile.Errors[0].Extensions)

		refresh := executeGraphQLWithToken(t, gatewayURL,
			`mutation($input: RefreshTokenInput!) { refreshToken(input: $input) { accessToken } }`,
			map[string]interface{}{"input": map[string]interface{}{"refreshToken": refreshToken}}, "")
		require.Len(t, refresh.Errors, 1)
		assert.Equal(t, map[string]interface{}{"code": "UNAUTHORIZED"}, refresh.Errors[0].Extensions)
	})
}
