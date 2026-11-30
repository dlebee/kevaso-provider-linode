package linodetest

import (
	"net"
	"os"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

// SSHClient is an SSH connection to m as root, open until the test ends: for what needs the
// connection itself rather than a command (a reverse forward, as testbed/registry's Tunnel opens).
// Like SSHCmd, it does not check m's host key: the machine is the run's own, made a moment ago.
func (b *Bed) SSHClient(t testing.TB, m Machine) *ssh.Client {
	t.Helper()
	raw, err := os.ReadFile(b.Key)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.ParsePrivateKey(raw)
	if err != nil {
		t.Fatalf("%s: %v", b.Key, err)
	}
	c, err := ssh.Dial("tcp", net.JoinHostPort(m.Public, "22"), &ssh.ClientConfig{
		User:            "root",
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         10 * time.Second,
	})
	if err != nil {
		t.Fatalf("ssh root@%s: %v", m.Public, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
