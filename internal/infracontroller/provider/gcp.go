package provider

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/api/compute/v1"
)

// GCPNodeProvider manages Compute Engine instances in one project and zone.
type GCPNodeProvider struct {
	cfg           CloudConfig
	project, zone string
	client        *compute.Service
}

// NewGCPNodeProvider uses Application Default Credentials unless a client is supplied.
func NewGCPNodeProvider(ctx context.Context, c Config, client *compute.Service) (*GCPNodeProvider, error) {
	c.Kind = KindGCP
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if client == nil {
		var err error
		client, err = compute.NewService(ctx)
		if err != nil {
			return nil, err
		}
	}
	return &GCPNodeProvider{c.Cloud, c.GCPProject, c.GCPZone, client}, nil
}

// wait checks the operation result even when the API returned HTTP success.
func (p *GCPNodeProvider) wait(ctx context.Context, op *compute.Operation) error {
	for op.Status != "DONE" {
		if op.Name == "" {
			return errors.New("missing Compute Engine operation name")
		}
		name := op.Name
		next, err := p.client.ZoneOperations.Wait(p.project, p.zone, name).Context(ctx).Do()
		if err != nil {
			return fmt.Errorf("wait for operation %s: %w", name, err)
		}
		op = next
		if op.Status != "DONE" {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
	}
	if op.Error != nil {
		if len(op.Error.Errors) > 0 {
			return fmt.Errorf("operation %s: %s", op.Name, op.Error.Errors[0].Message)
		}
		return fmt.Errorf("operation %s failed", op.Name)
	}
	return nil
}

// ProvisionNode creates a VM with a disposable boot disk and no external address.
func (p *GCPNodeProvider) ProvisionNode(ctx context.Context, s ProvisionSpec) (NodeRef, error) {
	machine, script, err := p.cfg.workerInit(s)
	if err != nil {
		return NodeRef{}, err
	}
	id := uuid.NewString()
	vm := &compute.Instance{
		Name:              "sl-" + id,
		MachineType:       "zones/" + p.zone + "/machineTypes/" + machine,
		Labels:            map[string]string{"serverledge-node": p.cfg.nodeKey(s.NodeName)},
		NetworkInterfaces: []*compute.NetworkInterface{{Subnetwork: p.cfg.Subnet}},
		Disks: []*compute.AttachedDisk{{
			Boot:             true,
			AutoDelete:       true,
			Type:             "PERSISTENT",
			InitializeParams: &compute.AttachedDiskInitializeParams{SourceImage: p.cfg.Image},
		}},
		Metadata: &compute.Metadata{Items: []*compute.MetadataItems{{Key: "startup-script", Value: &script}}},
	}
	op, err := p.client.Instances.Insert(p.project, p.zone, vm).RequestId(id).Context(ctx).Do()
	if err != nil {
		return NodeRef{}, fmt.Errorf("create Compute Engine instance %s: %w", vm.Name, err)
	}
	ref := NodeRef{NodeName: s.NodeName, ProviderID: vm.Name}
	if err = p.wait(ctx, op); err != nil {
		return ref, fmt.Errorf("create Compute Engine instance %s: %w", vm.Name, err)
	}
	return ref, nil
}

// TerminateNode verifies ownership before deleting a VM, including workers rediscovered via etcd.
func (p *GCPNodeProvider) TerminateNode(ctx context.Context, ref NodeRef) error {
	if ref.NodeName == "" {
		return errors.New("missing worker name")
	}
	key := p.cfg.nodeKey(ref.NodeName)
	var vm *compute.Instance
	if ref.ProviderID != "" {
		var err error
		vm, err = p.client.Instances.Get(p.project, p.zone, ref.ProviderID).Fields("name", "labels").Context(ctx).Do()
		if err != nil {
			return err
		}
	} else {
		list, err := p.client.Instances.List(p.project, p.zone).
			Filter("labels.serverledge-node = \""+key+"\"").MaxResults(2).
			Fields("items(name,labels)", "nextPageToken").Context(ctx).Do()
		if err != nil {
			return err
		}
		if len(list.Items) != 1 || list.NextPageToken != "" {
			return fmt.Errorf("expected one managed VM for %s", ref.NodeName)
		}
		vm = list.Items[0]
	}
	if vm.Name == "" || vm.Labels["serverledge-node"] != key || (ref.ProviderID != "" && ref.ProviderID != vm.Name) {
		return errors.New("Compute Engine worker identity mismatch")
	}
	op, err := p.client.Instances.Delete(p.project, p.zone, vm.Name).RequestId(uuid.NewString()).Context(ctx).Do()
	if err != nil {
		return err
	}
	return p.wait(ctx, op)
}
