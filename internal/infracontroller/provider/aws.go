package provider

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/google/uuid"
)

// AWSNodeProvider manages EC2 instances with private interfaces.
type AWSNodeProvider struct {
	cfg    CloudConfig
	group  string
	client *ec2.Client
}

// NewAWSNodeProvider uses the standard AWS credential chain unless a client is supplied.
func NewAWSNodeProvider(ctx context.Context, c Config, client *ec2.Client) (*AWSNodeProvider, error) {
	c.Kind = KindAWS
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if client == nil {
		cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(c.AWSRegion))
		if err != nil {
			return nil, err
		}
		client = ec2.NewFromConfig(cfg)
	}
	return &AWSNodeProvider{c.Cloud, c.AWSSecurityGroup, client}, nil
}

// ProvisionNode returns the EC2 ID immediately. The IC waits for worker registration.
func (p *AWSNodeProvider) ProvisionNode(ctx context.Context, s ProvisionSpec) (NodeRef, error) {
	machine, script, err := p.cfg.workerInit(s)
	if err != nil {
		return NodeRef{}, err
	}
	if len(script) > 16*1024 {
		return NodeRef{}, errors.New("worker configuration exceeds EC2 user data limit")
	}
	token := uuid.NewString()
	out, err := p.client.RunInstances(ctx, &ec2.RunInstancesInput{
		ImageId:         aws.String(p.cfg.Image),
		InstanceType:    types.InstanceType(machine),
		MinCount:        aws.Int32(1),
		MaxCount:        aws.Int32(1),
		ClientToken:     &token,
		UserData:        aws.String(base64.StdEncoding.EncodeToString([]byte(script))),
		MetadataOptions: &types.InstanceMetadataOptionsRequest{HttpTokens: types.HttpTokensStateRequired},
		NetworkInterfaces: []types.InstanceNetworkInterfaceSpecification{{
			DeviceIndex:              aws.Int32(0),
			SubnetId:                 &p.cfg.Subnet,
			Groups:                   []string{p.group},
			AssociatePublicIpAddress: aws.Bool(false),
			DeleteOnTermination:      aws.Bool(true),
		}},
		TagSpecifications: []types.TagSpecification{{ResourceType: types.ResourceTypeInstance, Tags: []types.Tag{
			{Key: aws.String("Name"), Value: &s.NodeName},
			{Key: aws.String("serverledge-node"), Value: aws.String(p.cfg.nodeKey(s.NodeName))},
		}}},
	})
	if err != nil {
		return NodeRef{}, fmt.Errorf("launch EC2 instance (client token %s): %w", token, err)
	}
	if len(out.Instances) != 1 || aws.ToString(out.Instances[0].InstanceId) == "" {
		return NodeRef{}, fmt.Errorf("invalid EC2 launch response for token %s", token)
	}
	return NodeRef{NodeName: s.NodeName, ProviderID: *out.Instances[0].InstanceId}, nil
}

// TerminateNode only accepts a unique owner tag. Discovery may lack the EC2 ID after restart.
func (p *AWSNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	if ref.NodeName == "" {
		return errors.New("missing worker name")
	}
	key := p.cfg.nodeKey(ref.NodeName)
	in := &ec2.DescribeInstancesInput{Filters: []types.Filter{
		{Name: aws.String("tag:serverledge-node"), Values: []string{key}},
		{Name: aws.String("instance-state-name"), Values: []string{"pending", "running", "stopping", "stopped", "shutting-down"}},
	}}
	if ref.ProviderID != "" {
		in.InstanceIds = []string{ref.ProviderID}
	}
	out, err := p.client.DescribeInstances(ctx, in)
	if err != nil {
		return err
	}
	var id string
	for _, r := range out.Reservations {
		for _, vm := range r.Instances {
			if id != "" || out.NextToken != nil {
				return errors.New("ambiguous EC2 worker identity")
			}
			id = aws.ToString(vm.InstanceId)
			owned := false
			for _, tag := range vm.Tags {
				if aws.ToString(tag.Key) == "serverledge-node" && aws.ToString(tag.Value) == key {
					owned = true
				}
			}
			if !owned || id == "" || (ref.ProviderID != "" && id != ref.ProviderID) {
				return errors.New("EC2 worker identity mismatch")
			}
		}
	}
	if id == "" {
		return fmt.Errorf("no managed EC2 instance found for %s", ref.NodeName)
	}
	ids := []string{id}
	if _, err = p.client.TerminateInstances(ctx, &ec2.TerminateInstancesInput{InstanceIds: ids}); err != nil {
		return err
	}
	waiter := ec2.NewInstanceTerminatedWaiter(p.client, func(o *ec2.InstanceTerminatedWaiterOptions) {
		o.MinDelay = 2 * time.Second
		o.MaxDelay = 5 * time.Second
	})
	timeout := 5 * time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	return waiter.Wait(ctx, &ec2.DescribeInstancesInput{InstanceIds: ids}, timeout)
}
