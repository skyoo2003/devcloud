// SPDX-License-Identifier: Apache-2.0

package iam

import (
	"context"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

func TestIAMProvider_ReturnsWhatWasCreated(t *testing.T) {
	p := newTestIAMProvider(t)
	do := func(action string, kv ...string) string {
		t.Helper()
		form := url.Values{"Action": {action}}
		for i := 0; i < len(kv); i += 2 {
			form.Set(kv[i], kv[i+1])
		}
		req := httptest.NewRequest("POST", "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp, err := p.HandleRequest(context.Background(), "", req)
		require.NoError(t, err)
		require.Equal(t, 200, resp.StatusCode, "%s: %s", action, resp.Body)
		return string(resp.Body)
	}
	const document = `{"Version":"2012-10-17","Statement":[]}`

	do("CreateRole", "RoleName", "r", "Path", "/app/", "Description", "d", "MaxSessionDuration", "7200",
		"AssumeRolePolicyDocument", document, "Tags.member.1.Key", "k", "Tags.member.1.Value", "v")
	role := do("GetRole", "RoleName", "r")
	for _, want := range []string{
		"<Path>/app/</Path>", ":role/app/r</Arn>", "<Description>d</Description>",
		"<MaxSessionDuration>7200</MaxSessionDuration>", "<Key>k</Key>", "%22Version%22",
	} {
		assert.Contains(t, role, want)
	}

	do("CreatePolicy", "PolicyName", "p", "PolicyDocument", document)
	const arn = "arn:aws:iam::000000000000:policy/p"
	assert.Contains(t, do("ListPolicyVersions", "PolicyArn", arn), "<VersionId>v1</VersionId>")
	assert.Contains(t, do("CreatePolicyVersion", "PolicyArn", arn, "PolicyDocument", document), "<VersionId>v2</VersionId>")
	do("AttachRolePolicy", "RoleName", "r", "PolicyArn", arn)
	policy := do("GetPolicy", "PolicyArn", arn)
	assert.Contains(t, policy, "<DefaultVersionId>v1</DefaultVersionId>")
	assert.Contains(t, policy, "<AttachmentCount>1</AttachmentCount>")

	// A role created again under the same name starts clean.
	do("DeleteRole", "RoleName", "r")
	do("CreateRole", "RoleName", "r", "AssumeRolePolicyDocument", document)
	assert.NotContains(t, do("ListRoleTags", "RoleName", "r"), "<Key>k</Key>")
	assert.NotContains(t, do("ListAttachedRolePolicies", "RoleName", "r"), arn)
}

func TestIAMStore_UpgradeGivesOldPoliciesAFirstVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "iam.db")
	old, err := sqlite.Open(path, iamMigrations[:17])
	require.NoError(t, err)
	const arn = "arn:aws:iam::000000000000:policy/old"
	_, err = old.DB().Exec(`INSERT INTO policies (policy_name, policy_id, arn, account_id, policy_document, created_at)
		VALUES ('old', 'id', ?, '000000000000', '{}', '2026-01-01 00:00:00')`, arn)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	store, err := NewIAMStore(path)
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	versions, err := store.ListPolicyVersions(arn)
	require.NoError(t, err)
	require.Len(t, versions, 1)
	assert.Equal(t, "v1", versions[0].VersionID)
	assert.True(t, versions[0].IsDefault)
}
