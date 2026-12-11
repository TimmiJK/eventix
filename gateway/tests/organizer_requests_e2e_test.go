package tests

import (
	jwtTokens "eventix/pkg/jwt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestE2E_OrganizerRequests(t *testing.T) {
	env := startAuthGateway(t)
	applicant := registerAndLoginHTTP(t, env, "organizer-applicant@example.com", "testpassword123", "Applicant")
	applicantToken := applicant["accessToken"].(string)
	adminToken := catalogAdminAccessToken(t, env)

	const submitQuery = `mutation($reason: String!) { submitOrganizerRequest(reason: $reason) }`
	const listQuery = `query { organizerRequests { id userId reason } }`
	const reviewQuery = `mutation($id: ID!, $approve: Boolean!) { reviewOrganizerRequest(id: $id, approve: $approve) }`

	submit := func(token, reason string) GraphQLResponse {
		return executeGraphQLWithToken(t, env.GatewayURL, submitQuery, map[string]interface{}{"reason": reason}, token)
	}
	list := func(token string) GraphQLResponse {
		return executeGraphQLWithToken(t, env.GatewayURL, listQuery, nil, token)
	}
	review := func(token, id string, approve bool) GraphQLResponse {
		return executeGraphQLWithToken(t, env.GatewayURL, reviewQuery, map[string]interface{}{"id": id, "approve": approve}, token)
	}
	requireErrorCode := func(response GraphQLResponse, code string) {
		t.Helper()
		require.Len(t, response.Errors, 1)
		assert.Equal(t, code, response.Errors[0].Extensions["code"])
	}
	submittedID := func(response GraphQLResponse) string {
		t.Helper()
		require.Empty(t, response.Errors)
		data, ok := response.Data.(map[string]interface{})
		require.True(t, ok)
		id, ok := data["submitOrganizerRequest"].(string)
		require.True(t, ok)
		_, err := uuid.Parse(id)
		require.NoError(t, err)
		return id
	}

	requireErrorCode(submit("", "Хочу проводить концерты"), "UNAUTHORIZED")
	requireErrorCode(submit(applicantToken, " \t "), "BAD_REQUEST")
	requireErrorCode(submit(applicantToken, strings.Repeat("я", 501)), "BAD_REQUEST")
	requireErrorCode(list(applicantToken), "FORBIDDEN")

	reason := "Хочу проводить концерты"
	requestID := submittedID(submit(applicantToken, "  "+reason+"  "))
	requireErrorCode(submit(applicantToken, reason), "FAILED_PRECONDITION")
	requireErrorCode(review(applicantToken, requestID, true), "FORBIDDEN")

	pending := list(adminToken)
	require.Empty(t, pending.Errors)
	assert.Equal(t, map[string]interface{}{"organizerRequests": []interface{}{
		map[string]interface{}{"id": requestID, "userId": applicant["userId"], "reason": reason},
	}}, pending.Data)

	rejection := review(adminToken, requestID, false)
	require.Empty(t, rejection.Errors)
	assert.Equal(t, map[string]interface{}{"reviewOrganizerRequest": true}, rejection.Data)
	requireErrorCode(review(adminToken, requestID, true), "CONFLICT")
	var role string
	require.NoError(t, env.DB.QueryRowContext(t.Context(), "SELECT role FROM users WHERE id = $1", applicant["userId"]).Scan(&role))
	assert.Equal(t, "user", role)

	secondID := submittedID(submit(applicantToken, reason))
	require.NotEqual(t, requestID, secondID)
	approval := review(adminToken, secondID, true)
	require.Empty(t, approval.Errors)
	assert.Equal(t, map[string]interface{}{"reviewOrganizerRequest": true}, approval.Data)
	requireErrorCode(review(adminToken, secondID, true), "CONFLICT")
	requireErrorCode(submit(applicantToken, reason), "FAILED_PRECONDITION")

	pending = list(adminToken)
	require.Empty(t, pending.Errors)
	assert.Equal(t, map[string]interface{}{"organizerRequests": []interface{}{}}, pending.Data)

	refresh := executeGraphQLWithToken(t, env.GatewayURL,
		`mutation($input: RefreshTokenInput!) { refreshToken(input: $input) { accessToken } }`,
		map[string]interface{}{"input": map[string]interface{}{"refreshToken": applicant["refreshToken"]}}, "")
	require.Empty(t, refresh.Errors)
	data, ok := refresh.Data.(map[string]interface{})
	require.True(t, ok)
	payload, ok := data["refreshToken"].(map[string]interface{})
	require.True(t, ok)
	accessToken, ok := payload["accessToken"].(string)
	require.True(t, ok)
	claims, err := jwtTokens.ValidateAccessToken(accessToken, e2eJWTSecret)
	require.NoError(t, err)
	assert.Equal(t, applicant["userId"], claims.UserID)
	assert.Equal(t, "organizer", claims.Role)
}
