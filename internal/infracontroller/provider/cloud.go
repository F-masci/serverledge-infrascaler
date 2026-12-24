package provider

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// CloudConfig describes a private worker image and its placement in a deployment.
type CloudConfig struct {
	Cluster     string
	Image       string
	Subnet      string
	MachineType string
	// MachineTypes overrides MachineType by ServerlEdge flavor.
	MachineTypes map[string]string
}

func (c CloudConfig) validate() error {
	if strings.TrimSpace(c.Cluster) == "" || strings.TrimSpace(c.Image) == "" || strings.TrimSpace(c.Subnet) == "" {
		return errors.New("cloud-cluster, cloud-image and cloud-subnet are required")
	}
	if c.MachineType == "" && len(c.MachineTypes) == 0 {
		return errors.New("specify cloud-machine-type or a mapping for each flavor")
	}
	return nil
}

// nodeKey is stable across IC restarts and fits both EC2 tags and GCE labels.
func (c CloudConfig) nodeKey(name string) string {
	h := sha256.Sum256([]byte(c.Cluster + "\x00" + name))
	return fmt.Sprintf("sl-%x", h[:16])
}

// workerInit configures the image's systemd unit. No credentials are passed in user data.
func (c CloudConfig) workerInit(spec ProvisionSpec) (machine, script string, err error) {
	if spec.NodeName == "" || spec.RingID == "" || spec.Area == "" {
		return "", "", errors.New("cloud workers require node name, area and ring")
	}
	if len(spec.ExtraEnv) != 0 {
		return "", "", errors.New("cloud workers do not support ExtraEnv in instance metadata")
	}
	endpoint := spec.EtcdAddress
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.User != nil || u.Hostname() == "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", "", errors.New("cloud workers require an etcd host:port")
	}
	ip := net.ParseIP(u.Hostname())
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 || strings.EqualFold(u.Hostname(), "localhost") || ip.IsLoopback() || ip.IsUnspecified() {
		return "", "", errors.New("cloud workers require a reachable etcd host:port")
	}
	machine = c.MachineTypes[spec.Flavor]
	if machine == "" {
		machine = c.MachineType
	}
	if machine == "" {
		return "", "", fmt.Errorf("no cloud machine type for flavor %q", spec.Flavor)
	}
	cfg := workerTOML("", spec, 1323, 9876)
	script = `#!/bin/sh
set -eu
umask 077
install -d -m 0755 /etc/serverledge
printf '%s' '` + base64.StdEncoding.EncodeToString([]byte(cfg)) + `' | base64 -d > /etc/serverledge/node.toml
chmod 0644 /etc/serverledge/node.toml
systemctl enable --now serverledge.service
`
	return machine, script, nil
}
