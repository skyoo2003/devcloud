// SPDX-License-Identifier: Apache-2.0

// internal/services/sns/provider.go
package sns

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/shared/crud"
)

const defaultAccountID = plugin.DefaultAccountID
const defaultRegion = shared.DefaultRegion

type Provider struct {
	store      *SNSStore
	serverPort int

	// Lambda deliveries outlive the Publish call and end with the provider.
	deliveryCtx    context.Context
	deliveryCancel context.CancelFunc
	deliveryMu     sync.Mutex
	deliveryWG     sync.WaitGroup
}

func (p *Provider) ServiceID() string             { return "sns" }
func (p *Provider) ServiceName() string           { return "SimpleNotificationService" }
func (p *Provider) Protocol() plugin.ProtocolType { return plugin.ProtocolQuery }

func (p *Provider) Init(cfg plugin.PluginConfig) error {
	dataDir := cfg.DataDir
	if dataDir == "" {
		dataDir = "."
	}
	store, err := NewSNSStore(filepath.Join(dataDir, "sns"))
	if err != nil {
		return err
	}
	records, err := crud.Snapshot("sns", []string{"PlatformApplication", "PlatformEndpoint", "PlatformApplicationAttribute", "EndpointAttribute", "EndpointsByPlatformApplication", "SMSAttribute", "SMSSandboxPhoneNumber", "SMSSandboxAccountStatus"})
	if err == nil {
		err = store.ImportLegacy(records)
	}
	if err != nil {
		_ = store.Close()
		return err
	}
	p.store = store
	if port, ok := cfg.Options["server_port"].(int); ok {
		p.serverPort = port
	}
	p.deliveryCtx, p.deliveryCancel = context.WithCancel(context.Background())
	return nil
}

func (p *Provider) Shutdown(_ context.Context) error {
	if p.store != nil {
		p.deliveryMu.Lock()
		p.deliveryCancel()
		p.deliveryMu.Unlock()
		p.deliveryWG.Wait()
		return p.store.Close()
	}
	return nil
}

func (p *Provider) HandleRequest(_ context.Context, op string, req *http.Request) (*plugin.Response, error) {
	if err := req.ParseForm(); err != nil {
		return snsError("InvalidParameterValue", "failed to parse form body", http.StatusBadRequest), nil
	}
	action := op
	if action == "" {
		action = req.FormValue("Action")
	}
	switch action {
	case "PublishBatch":
		return p.publishBatch(req)
	case "CreateSMSSandboxPhoneNumber", "VerifySMSSandboxPhoneNumber", "ListSMSSandboxPhoneNumbers", "DeleteSMSSandboxPhoneNumber", "GetSMSSandboxAccountStatus":
		return p.handleSandbox(action, req)
	case "CreatePlatformApplication", "GetPlatformApplicationAttributes", "ListPlatformApplications", "SetPlatformApplicationAttributes", "DeletePlatformApplication", "CreatePlatformEndpoint", "GetEndpointAttributes", "ListEndpointsByPlatformApplication", "SetEndpointAttributes", "DeleteEndpoint":
		return p.handleMobile(action, req)
	case "SetSMSAttributes", "GetSMSAttributes", "OptInPhoneNumber":
		return p.handleSMSSettings(action, req)
	case "CreateTopic":
		return p.createTopic(req)
	case "DeleteTopic":
		return p.deleteTopic(req)
	case "ListTopics":
		return p.listTopics(req)
	case "Subscribe":
		return p.subscribe(req)
	case "Unsubscribe":
		return p.unsubscribe(req)
	case "ListSubscriptions":
		return p.listSubscriptions(req)
	case "ListSubscriptionsByTopic":
		return p.listSubscriptionsByTopic(req)
	case "Publish":
		return p.publish(req)
	case "GetTopicAttributes":
		return p.getTopicAttributes(req)
	case "SetSubscriptionAttributes":
		return p.setSubscriptionAttributes(req)
	case "SetTopicAttributes":
		return p.setTopicAttributes(req)
	case "GetSubscriptionAttributes":
		return p.getSubscriptionAttributes(req)
	case "AddPermission":
		return p.addPermission(req)
	case "RemovePermission":
		return p.removePermission(req)
	case "TagResource":
		return p.tagResource(req)
	case "UntagResource":
		return p.untagResource(req)
	case "ListTagsForResource":
		return p.listTagsForResource(req)
	case "ListPhoneNumbersOptedOut":
		return p.listPhoneNumbersOptedOut(req)
	case "CheckIfPhoneNumberIsOptedOut":
		return p.checkIfPhoneNumberIsOptedOut(req)
	case "PutDataProtectionPolicy":
		return p.putDataProtectionPolicy(req)
	case "GetDataProtectionPolicy":
		return p.getDataProtectionPolicy(req)
	case "ConfirmSubscription":
		return p.confirmSubscription(req)
	default:
		return snsError("NotImplemented", fmt.Sprintf("operation not implemented: %s", action), http.StatusNotImplemented), nil
	}
}

func (p *Provider) ListResources(_ context.Context) ([]plugin.Resource, error) {
	topics, err := p.store.ListTopics(defaultAccountID)
	if err != nil {
		return nil, err
	}
	resources := make([]plugin.Resource, 0, len(topics))
	for _, t := range topics {
		resources = append(resources, plugin.Resource{Type: "topic", ID: t.ARN, Name: t.Name})
	}
	return resources, nil
}

// --- operation handlers ---

// defaultDeliveryPolicy is what SNS reports for a topic without its own policy.
const defaultDeliveryPolicy = `{"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"},"disableSubscriptionOverrides":false,"defaultRequestPolicy":{"headerContentType":"text/plain; charset=UTF-8"}}}`

// defaultTopicPolicy is the access policy SNS gives a new topic: only the owner
// may use it.
func defaultTopicPolicy(topic *Topic) string {
	return fmt.Sprintf(`{"Version":"2008-10-17","Id":"__default_policy_ID","Statement":[{"Sid":"__default_statement_ID","Effect":"Allow","Principal":{"AWS":"*"},"Action":["SNS:GetTopicAttributes","SNS:SetTopicAttributes","SNS:AddPermission","SNS:RemovePermission","SNS:DeleteTopic","SNS:Subscribe","SNS:ListSubscriptionsByTopic","SNS:Publish"],"Resource":%q,"Condition":{"StringEquals":{"AWS:SourceOwner":%q}}}]}`, topic.ARN, topic.AccountID)
}

func (p *Provider) createTopic(req *http.Request) (*plugin.Response, error) {
	name := req.FormValue("Name")
	if name == "" {
		return snsError("InvalidParameter", "Name is required", http.StatusBadRequest), nil
	}
	arn := fmt.Sprintf("arn:aws:sns:%s:%s:%s", defaultRegion, defaultAccountID, name)
	attrs, err := queryStringMap(req.Form, "Attributes")
	if err != nil {
		return canonicalSNSError(err)
	}
	t, err := p.store.CreateTopicWithAttributes(arn, name, defaultAccountID, attrs)
	if err != nil {
		return canonicalSNSError(err)
	}
	if err := p.store.TagResource(t.ARN, requestTags(req)); err != nil {
		return nil, err
	}
	type result struct {
		TopicArn string `xml:"TopicArn"`
	}
	type response struct {
		XMLName xml.Name `xml:"CreateTopicResponse"`
		Result  result   `xml:"CreateTopicResult"`
	}
	return xmlResp(http.StatusOK, response{Result: result{TopicArn: t.ARN}})
}

func (p *Provider) deleteTopic(req *http.Request) (*plugin.Response, error) {
	arn := req.FormValue("TopicArn")
	if arn == "" {
		return snsError("InvalidParameter", "TopicArn is required", http.StatusBadRequest), nil
	}
	if err := p.store.DeleteTopic(arn); err != nil {
		if err == ErrTopicNotFound {
			return snsError("NotFound", "topic not found", http.StatusBadRequest), nil
		}
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"DeleteTopicResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) listTopics(req *http.Request) (*plugin.Response, error) {
	topics, err := p.store.ListTopics(defaultAccountID)
	if err != nil {
		return nil, err
	}
	type member struct {
		TopicArn string `xml:"TopicArn"`
	}
	type result struct {
		Topics []member `xml:"Topics>member"`
	}
	type response struct {
		XMLName xml.Name `xml:"ListTopicsResponse"`
		Result  result   `xml:"ListTopicsResult"`
	}
	resp := response{}
	for _, t := range topics {
		resp.Result.Topics = append(resp.Result.Topics, member{TopicArn: t.ARN})
	}
	return xmlResp(http.StatusOK, resp)
}

func (p *Provider) subscribe(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	protocol := req.FormValue("Protocol")
	endpoint := req.FormValue("Endpoint")
	if topicARN == "" || protocol == "" {
		return snsError("InvalidParameter", "TopicArn and Protocol are required", http.StatusBadRequest), nil
	}
	attrs, err := queryStringMap(req.Form, "Attributes")
	if err != nil {
		return canonicalSNSError(err)
	}
	topic, err := p.store.GetTopic(topicARN)
	if err != nil {
		if errors.Is(err, ErrTopicNotFound) {
			return snsError("NotFound", "topic not found", http.StatusBadRequest), nil
		}
		return nil, err
	}
	if topic.Attributes["FifoTopic"] == "true" && protocol != "sqs" {
		return canonicalSNSError(invalidSNS("FIFO topics deliver only to SQS queues"))
	}
	subARN := fmt.Sprintf("arn:aws:sns:%s:%s:%s:%s", defaultRegion, defaultAccountID, topicARNName(topicARN), randomID(8))
	sub, err := p.store.Subscribe(subARN, topicARN, protocol, endpoint, defaultAccountID, attrs)
	if err != nil {
		if errors.Is(err, ErrSNSInvalidParameter) {
			return canonicalSNSError(err)
		}
		return nil, err
	}
	type result struct {
		SubscriptionArn string `xml:"SubscriptionArn"`
	}
	type response struct {
		XMLName xml.Name `xml:"SubscribeResponse"`
		Result  result   `xml:"SubscribeResult"`
	}
	return xmlResp(http.StatusOK, response{Result: result{SubscriptionArn: sub.ARN}})
}

func (p *Provider) unsubscribe(req *http.Request) (*plugin.Response, error) {
	arn := req.FormValue("SubscriptionArn")
	if arn == "" {
		return snsError("InvalidParameter", "SubscriptionArn is required", http.StatusBadRequest), nil
	}
	if err := p.store.Unsubscribe(arn); err != nil {
		return snsError("NotFound", "subscription not found", http.StatusBadRequest), nil
	}
	type response struct {
		XMLName xml.Name `xml:"UnsubscribeResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) listSubscriptions(req *http.Request) (*plugin.Response, error) {
	subs, err := p.store.ListSubscriptions(defaultAccountID)
	if err != nil {
		return nil, err
	}
	return xmlSubscriptionList("ListSubscriptionsResponse", "ListSubscriptionsResult", subs)
}

func (p *Provider) listSubscriptionsByTopic(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	if topicARN == "" {
		return snsError("InvalidParameter", "TopicArn is required", http.StatusBadRequest), nil
	}
	subs, err := p.store.ListSubscriptionsByTopic(topicARN)
	if err != nil {
		return nil, err
	}
	return xmlSubscriptionList("ListSubscriptionsByTopicResponse", "ListSubscriptionsByTopicResult", subs)
}

func (p *Provider) publish(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	if topicARN == "" {
		return canonicalSNSError(invalidSNS("TopicArn required"))
	}
	entry, e := parsePublishEntry(req.Form)
	if e != nil {
		return canonicalSNSError(e)
	}
	if publishPayloadBytes(entry) > 262144 {
		return canonicalSNSError(invalidSNS("message exceeds 256 KiB"))
	}
	v, e := p.publishEntry(req.Context(), topicARN, entry)
	if e != nil {
		if errors.Is(e, ErrTopicNotFound) {
			return snsError("NotFound", "topic not found", 400), nil
		}
		return canonicalSNSError(e)
	}
	return snsXML("Publish", publishedMember{MessageID: v.MessageID, SequenceNumber: v.SequenceNumber})
}

func (p *Provider) getTopicAttributes(req *http.Request) (*plugin.Response, error) {
	arn := req.FormValue("TopicArn")
	if arn == "" {
		return snsError("InvalidParameter", "TopicArn is required", http.StatusBadRequest), nil
	}
	topic, err := p.store.GetTopic(arn)
	if err != nil {
		if err == ErrTopicNotFound {
			return snsError("NotFound", "topic not found", http.StatusBadRequest), nil
		}
		return nil, err
	}
	// Count confirmed subscriptions
	subs, _ := p.store.ListSubscriptionsByTopic(arn)
	confirmedCount := 0
	for _, s := range subs {
		if s.Confirmed {
			confirmedCount++
		}
	}

	type entry struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	}
	type result struct {
		Attributes []entry `xml:"Attributes>entry"`
	}
	type response struct {
		XMLName xml.Name `xml:"GetTopicAttributesResponse"`
		Result  result   `xml:"GetTopicAttributesResult"`
	}
	values := map[string]string{
		"TopicArn":                topic.ARN,
		"DisplayName":             "",
		"Owner":                   topic.AccountID,
		"Policy":                  defaultTopicPolicy(topic),
		"SubscriptionsConfirmed":  strconv.Itoa(confirmedCount),
		"SubscriptionsPending":    strconv.Itoa(len(subs) - confirmedCount),
		"SubscriptionsDeleted":    "0",
		"EffectiveDeliveryPolicy": defaultDeliveryPolicy,
	}
	for k, v := range topic.Attributes {
		if v != "" {
			values[k] = v
		}
	}
	attrs := make([]entry, 0, len(values))
	for _, k := range slices.Sorted(maps.Keys(values)) {
		attrs = append(attrs, entry{Key: k, Value: values[k]})
	}
	return xmlResp(http.StatusOK, response{Result: result{Attributes: attrs}})
}

func (p *Provider) setSubscriptionAttributes(req *http.Request) (*plugin.Response, error) {
	subARN := req.FormValue("SubscriptionArn")
	attrName := req.FormValue("AttributeName")
	attrValue := req.FormValue("AttributeValue")
	if subARN == "" || attrName == "" {
		return snsError("InvalidParameter", "SubscriptionArn and AttributeName are required", http.StatusBadRequest), nil
	}
	if err := p.store.SetSubscriptionAttribute(subARN, attrName, attrValue); err != nil {
		if err == ErrSubscriptionNotFound {
			return snsError("NotFound", "subscription not found", http.StatusBadRequest), nil
		}
		if errors.Is(err, ErrSNSInvalidParameter) {
			return canonicalSNSError(err)
		}
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"SetSubscriptionAttributesResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) setTopicAttributes(req *http.Request) (*plugin.Response, error) {
	arn, key := req.FormValue("TopicArn"), req.FormValue("AttributeName")
	if arn == "" || key == "" {
		return canonicalSNSError(invalidSNS("TopicArn and AttributeName required"))
	}
	if e := p.store.SetTopicAttribute(arn, key, req.FormValue("AttributeValue")); e != nil {
		if errors.Is(e, ErrTopicNotFound) {
			return snsError("NotFound", "topic not found", 400), nil
		}
		return canonicalSNSError(e)
	}
	return snsUnit("SetTopicAttributes")
}

func (p *Provider) getSubscriptionAttributes(req *http.Request) (*plugin.Response, error) {
	subARN := req.FormValue("SubscriptionArn")
	if subARN == "" {
		return snsError("InvalidParameter", "SubscriptionArn is required", http.StatusBadRequest), nil
	}
	attrs, sub, err := p.store.GetSubscriptionAttributes(subARN)
	if err != nil {
		if err == ErrSubscriptionNotFound {
			return snsError("NotFound", "subscription not found", http.StatusBadRequest), nil
		}
		return nil, err
	}
	// Always include built-in attributes
	type entry struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	}
	type result struct {
		Attributes []entry `xml:"Attributes>entry"`
	}
	type response struct {
		XMLName xml.Name `xml:"GetSubscriptionAttributesResponse"`
		Result  result   `xml:"GetSubscriptionAttributesResult"`
	}
	entries := []entry{
		{Key: "SubscriptionArn", Value: sub.ARN},
		{Key: "TopicArn", Value: sub.TopicARN},
		{Key: "Protocol", Value: sub.Protocol},
		{Key: "Endpoint", Value: sub.Endpoint},
		{Key: "Owner", Value: sub.AccountID},
		{Key: "PendingConfirmation", Value: strconv.FormatBool(!sub.Confirmed)},
		{Key: "ConfirmationWasAuthenticated", Value: strconv.FormatBool(sub.Confirmed)},
	}
	for k, v := range attrs {
		entries = append(entries, entry{Key: k, Value: v})
	}
	return xmlResp(http.StatusOK, response{Result: result{Attributes: entries}})
}

func (p *Provider) addPermission(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	label := req.FormValue("Label")
	if topicARN == "" || label == "" {
		return snsError("InvalidParameter", "TopicArn and Label are required", http.StatusBadRequest), nil
	}
	// Collect list params: AWSAccountId.member.1, AWSAccountId.member.2, ...
	var accountIDs []string
	for i := 1; ; i++ {
		v := req.FormValue(fmt.Sprintf("AWSAccountId.member.%d", i))
		if v == "" {
			break
		}
		accountIDs = append(accountIDs, v)
	}
	var actions []string
	for i := 1; ; i++ {
		v := req.FormValue(fmt.Sprintf("ActionName.member.%d", i))
		if v == "" {
			break
		}
		actions = append(actions, v)
	}
	if err := p.store.AddPermission(topicARN, label, accountIDs, actions); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"AddPermissionResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) removePermission(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	label := req.FormValue("Label")
	if topicARN == "" || label == "" {
		return snsError("InvalidParameter", "TopicArn and Label are required", http.StatusBadRequest), nil
	}
	if err := p.store.RemovePermission(topicARN, label); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"RemovePermissionResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func requestTags(req *http.Request) map[string]string {
	tags := map[string]string{}
	for i := 1; ; i++ {
		k := req.FormValue(fmt.Sprintf("Tags.member.%d.Key", i))
		if k == "" {
			return tags
		}
		tags[k] = req.FormValue(fmt.Sprintf("Tags.member.%d.Value", i))
	}
}

func (p *Provider) tagResource(req *http.Request) (*plugin.Response, error) {
	resourceARN := req.FormValue("ResourceArn")
	if resourceARN == "" {
		return snsError("InvalidParameter", "ResourceArn is required", http.StatusBadRequest), nil
	}
	if err := p.store.TagResource(resourceARN, requestTags(req)); err != nil {
		return nil, err
	}
	type result struct {
		XMLName xml.Name `xml:"TagResourceResult"`
	}
	type response struct {
		XMLName           xml.Name `xml:"TagResourceResponse"`
		TagResourceResult result   `xml:"TagResourceResult"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) untagResource(req *http.Request) (*plugin.Response, error) {
	resourceARN := req.FormValue("ResourceArn")
	if resourceARN == "" {
		return snsError("InvalidParameter", "ResourceArn is required", http.StatusBadRequest), nil
	}
	var keys []string
	for i := 1; ; i++ {
		k := req.FormValue(fmt.Sprintf("TagKeys.member.%d", i))
		if k == "" {
			break
		}
		keys = append(keys, k)
	}
	if err := p.store.UntagResource(resourceARN, keys); err != nil {
		return nil, err
	}
	type untagResult struct {
		XMLName xml.Name `xml:"UntagResourceResult"`
	}
	type response struct {
		XMLName             xml.Name    `xml:"UntagResourceResponse"`
		UntagResourceResult untagResult `xml:"UntagResourceResult"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) listTagsForResource(req *http.Request) (*plugin.Response, error) {
	resourceARN := req.FormValue("ResourceArn")
	if resourceARN == "" {
		return snsError("InvalidParameter", "ResourceArn is required", http.StatusBadRequest), nil
	}
	tags, err := p.store.ListTagsForResource(resourceARN)
	if err != nil {
		return nil, err
	}
	type tagMember struct {
		Key   string `xml:"Key"`
		Value string `xml:"Value"`
	}
	type result struct {
		Tags []tagMember `xml:"Tags>member"`
	}
	type response struct {
		XMLName xml.Name `xml:"ListTagsForResourceResponse"`
		Result  result   `xml:"ListTagsForResourceResult"`
	}
	resp := response{}
	for k, v := range tags {
		resp.Result.Tags = append(resp.Result.Tags, tagMember{Key: k, Value: v})
	}
	return xmlResp(http.StatusOK, resp)
}

func (p *Provider) listPhoneNumbersOptedOut(req *http.Request) (*plugin.Response, error) {
	return p.handleSMSSettings("ListPhoneNumbersOptedOut", req)
}

func (p *Provider) checkIfPhoneNumberIsOptedOut(req *http.Request) (*plugin.Response, error) {
	return p.handleSMSSettings("CheckIfPhoneNumberIsOptedOut", req)
}

func (p *Provider) putDataProtectionPolicy(req *http.Request) (*plugin.Response, error) {
	resourceARN := req.FormValue("ResourceArn")
	policy := req.FormValue("DataProtectionPolicy")
	if resourceARN == "" {
		return snsError("InvalidParameter", "ResourceArn is required", http.StatusBadRequest), nil
	}
	if err := p.store.PutDataProtectionPolicy(resourceARN, policy); err != nil {
		return nil, err
	}
	type response struct {
		XMLName xml.Name `xml:"PutDataProtectionPolicyResponse"`
	}
	return xmlResp(http.StatusOK, response{})
}

func (p *Provider) getDataProtectionPolicy(req *http.Request) (*plugin.Response, error) {
	resourceARN := req.FormValue("ResourceArn")
	if resourceARN == "" {
		return snsError("InvalidParameter", "ResourceArn is required", http.StatusBadRequest), nil
	}
	policy, err := p.store.GetDataProtectionPolicy(resourceARN)
	if err != nil {
		return nil, err
	}
	type result struct {
		DataProtectionPolicy string `xml:"DataProtectionPolicy"`
	}
	type response struct {
		XMLName xml.Name `xml:"GetDataProtectionPolicyResponse"`
		Result  result   `xml:"GetDataProtectionPolicyResult"`
	}
	return xmlResp(http.StatusOK, response{Result: result{DataProtectionPolicy: policy}})
}

func (p *Provider) confirmSubscription(req *http.Request) (*plugin.Response, error) {
	topicARN := req.FormValue("TopicArn")
	token := req.FormValue("Token")
	if topicARN == "" || token == "" {
		return snsError("InvalidParameter", "TopicArn and Token are required", http.StatusBadRequest), nil
	}
	// For dev/test: find a pending subscription for this topic and confirm it.
	subs, err := p.store.ListSubscriptionsByTopic(topicARN)
	if err != nil {
		return nil, err
	}
	// Pick the first unconfirmed subscription (token matching not required for dev emulator).
	subARN := "pending confirmation"
	for _, sub := range subs {
		if !sub.Confirmed {
			if err := p.store.ConfirmSubscription(sub.ARN); err != nil {
				return nil, err
			}
			subARN = sub.ARN
			break
		}
	}
	type result struct {
		SubscriptionArn string `xml:"SubscriptionArn"`
	}
	type response struct {
		XMLName xml.Name `xml:"ConfirmSubscriptionResponse"`
		Result  result   `xml:"ConfirmSubscriptionResult"`
	}
	return xmlResp(http.StatusOK, response{Result: result{SubscriptionArn: subARN}})
}

// --- helpers ---

func randomID(n int) string {
	b := make([]byte, n)
	rand.Read(b) //nolint:errcheck
	return hex.EncodeToString(b)
}

func topicARNName(arn string) string {
	parts := strings.Split(arn, ":")
	if len(parts) > 0 {
		return parts[len(parts)-1]
	}
	return arn
}

func xmlResp(status int, v any) (*plugin.Response, error) {
	body, err := xml.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &plugin.Response{StatusCode: status, ContentType: "text/xml", Body: body}, nil
}

type snsErrorResponse struct {
	XMLName xml.Name `xml:"ErrorResponse"`
	Error   struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	} `xml:"Error"`
}

func snsError(code, message string, status int) *plugin.Response {
	e := snsErrorResponse{}
	e.Error.Code = code
	e.Error.Message = message
	body, _ := xml.Marshal(e)
	return &plugin.Response{StatusCode: status, ContentType: "text/xml", Body: body}
}

type subMember struct {
	SubscriptionArn string `xml:"SubscriptionArn"`
	TopicArn        string `xml:"TopicArn"`
	Protocol        string `xml:"Protocol"`
	Endpoint        string `xml:"Endpoint"`
	Owner           string `xml:"Owner"`
}

func xmlSubscriptionList(respTag, resultTag string, subs []Subscription) (*plugin.Response, error) {
	members := make([]subMember, 0, len(subs))
	for _, s := range subs {
		members = append(members, subMember{
			SubscriptionArn: s.ARN,
			TopicArn:        s.TopicARN,
			Protocol:        s.Protocol,
			Endpoint:        s.Endpoint,
			Owner:           s.AccountID,
		})
	}
	// Build <Subscriptions><member>...</member></Subscriptions> without extra wrapper element.
	type subsXML struct {
		XMLName xml.Name    `xml:"Subscriptions"`
		Members []subMember `xml:"member"`
	}
	innerBytes, err := xml.Marshal(subsXML{Members: members})
	if err != nil {
		return nil, err
	}
	xmlBytes := []byte(fmt.Sprintf("<%s><%s>%s</%s></%s>", respTag, resultTag, string(innerBytes), resultTag, respTag))
	return &plugin.Response{StatusCode: http.StatusOK, ContentType: "text/xml", Body: xmlBytes}, nil
}

func init() {
	plugin.DefaultRegistry.Register("sns", func() plugin.ServicePlugin {
		return &Provider{}
	})
}
