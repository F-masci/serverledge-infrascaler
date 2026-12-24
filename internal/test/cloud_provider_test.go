package test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/serverledge-faas/serverledge/internal/infracontroller/provider"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/option"
)

func cloudFixture() (provider.Config, provider.ProvisionSpec) {
	c := provider.DefaultConfig()
	c.Cloud = provider.CloudConfig{Cluster: "test", Image: "worker", Subnet: "private", MachineTypes: map[string]string{"small": "machine1"}}
	return c, provider.ProvisionSpec{NodeName: "ROME-amd64-1", Area: "ROME", RingID: "amd64", Arch: "amd64", EtcdAddress: "10.1.1.1:2379", Flavor: "small", MemoryMB: 512, CPUs: 1, Weight: 1}
}

// Exercise the real EC2 query serializer and waiter without AWS credentials.
func TestAWSNodeProvider(t *testing.T) {
	c, spec := cloudFixture()
	c.AWSRegion, c.AWSSecurityGroup = "eu-west-1", "sg-worker"
	var key, script string
	terminated := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		switch r.FormValue("Action") {
		case "RunInstances":
			key = r.FormValue("TagSpecification.1.Tag.2.Value")
			script = r.FormValue("UserData")
			if r.FormValue("InstanceType") != "machine1" || r.FormValue("NetworkInterface.1.AssociatePublicIpAddress") != "false" || r.FormValue("ClientToken") == "" {
				t.Error("wrong EC2 launch parameters")
			}
			fmt.Fprint(w, "<RunInstancesResponse><instancesSet><item><instanceId>i-123</instanceId></item></instancesSet></RunInstancesResponse>")
		case "DescribeInstances":
			state := "running"
			if terminated {
				state = "terminated"
			}
			fmt.Fprintf(w, "<DescribeInstancesResponse><reservationSet><item><instancesSet><item><instanceId>i-123</instanceId><instanceState><name>%s</name></instanceState><tagSet><item><key>serverledge-node</key><value>%s</value></item></tagSet></item></instancesSet></item></reservationSet></DescribeInstancesResponse>", state, key)
		case "TerminateInstances":
			if r.FormValue("InstanceId.1") != "i-123" {
				t.Error("wrong EC2 instance")
			}
			terminated = true
			fmt.Fprint(w, "<TerminateInstancesResponse/>")
		default:
			t.Error("unexpected EC2 action")
		}
	}))
	defer server.Close()
	client := ec2.New(ec2.Options{Region: c.AWSRegion, BaseEndpoint: &server.URL, Credentials: aws.AnonymousCredentials{}})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	p, err := provider.NewAWSNodeProvider(ctx, c, client)
	require.NoError(t, err)
	ref, err := p.ProvisionNode(ctx, spec)
	require.NoError(t, err)
	require.Equal(t, "i-123", ref.ProviderID)
	raw, err := base64.StdEncoding.DecodeString(script)
	require.NoError(t, err)
	require.Contains(t, string(raw), "serverledge.service")
	require.Error(t, p.TerminateNode(ctx, provider.NodeRef{NodeName: "another"}))
	require.False(t, terminated)
	ref.ProviderID = ""
	require.NoError(t, p.TerminateNode(ctx, ref))
	require.True(t, terminated)
}

// Check the startup script, ownership guard and asynchronous zonal operation.
func TestGCPNodeProvider(t *testing.T) {
	c, spec := cloudFixture()
	c.GCPProject, c.GCPZone = "project", "europe-west1-b"
	var vm compute.Instance
	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/operations/create/wait"):
			fmt.Fprint(w, `{"status":"DONE"}`)
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/instances"):
			if err := json.NewDecoder(r.Body).Decode(&vm); err != nil {
				t.Error(err)
			}
			fmt.Fprint(w, `{"name":"create","status":"PENDING"}`)
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/instances"):
			json.NewEncoder(w).Encode(compute.InstanceList{Items: []*compute.Instance{&vm}})
		case r.Method == "GET":
			json.NewEncoder(w).Encode(vm)
		case r.Method == "DELETE" && strings.HasSuffix(r.URL.Path, "/"+vm.Name):
			deleted = true
			fmt.Fprint(w, `{"status":"DONE"}`)
		default:
			t.Error("unexpected GCE request", r.URL.Path)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client, err := compute.NewService(ctx, option.WithEndpoint(server.URL+"/"), option.WithoutAuthentication())
	require.NoError(t, err)
	p, err := provider.NewGCPNodeProvider(ctx, c, client)
	require.NoError(t, err)
	ref, err := p.ProvisionNode(ctx, spec)
	require.NoError(t, err)
	require.Equal(t, vm.Name, ref.ProviderID)
	require.Equal(t, "zones/europe-west1-b/machineTypes/machine1", vm.MachineType)
	require.True(t, vm.Disks[0].AutoDelete)
	require.Empty(t, vm.NetworkInterfaces[0].AccessConfigs)
	require.Contains(t, *vm.Metadata.Items[0].Value, "serverledge.service")
	require.Error(t, p.TerminateNode(ctx, provider.NodeRef{NodeName: "another", ProviderID: ref.ProviderID}))
	require.False(t, deleted)
	ref.ProviderID = ""
	require.NoError(t, p.TerminateNode(ctx, ref))
	require.True(t, deleted)
}
