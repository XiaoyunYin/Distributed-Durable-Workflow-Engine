package j6witness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const SlotAnnotation = "j6.durable-agent/slots"

// ErrNoObservedContainer means the API server does not show a running container
// for the slot yet. A replacement pod can claim before its status catches up, so
// the permit handler lists again inside its request budget (Amendment 3).
// ErrAmbiguousOwner is refused at once.
var (
	ErrNoObservedContainer = errors.New("slot has no observed container")
	ErrAmbiguousOwner      = errors.New("ambiguous slot ownership")
)

type ContainerState struct {
	ID       string    `json:"containerID"`
	Finished time.Time `json:"finishedAt"`
	ExitCode *int      `json:"exitCode"`
}

type Pod struct {
	Metadata struct {
		Name        string            `json:"name"`
		UID         string            `json:"uid"`
		Deleted     *time.Time        `json:"deletionTimestamp"`
		Annotations map[string]string `json:"annotations"`
	} `json:"metadata"`
	Status struct {
		IP         string `json:"podIP"`
		Conditions []struct {
			Type   string    `json:"type"`
			Status string    `json:"status"`
			At     time.Time `json:"lastTransitionTime"`
		} `json:"conditions"`
		Containers []struct {
			Name         string `json:"name"`
			ID           string `json:"containerID"`
			RestartCount int    `json:"restartCount"`
			Ready        bool   `json:"ready"`
			State        struct {
				Running *struct {
					Started time.Time `json:"startedAt"`
				} `json:"running"`
				Terminated *ContainerState `json:"terminated"`
			} `json:"state"`
			LastState struct {
				Terminated *ContainerState `json:"terminated"`
			} `json:"lastState"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

type Pods struct {
	Client                                          *http.Client
	NodeClient                                      *http.Client
	Endpoint, Token, Namespace, Selector, Container string
	NodeEndpoint, NodeToken                         string
}

func getJSON(ctx context.Context, client *http.Client, endpoint, token string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("read-only observer returned HTTP %d", response.StatusCode)
	}
	const limit = 2 << 20
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return err
	}
	if len(raw) > limit {
		return errors.New("read-only observer response exceeds limit")
	}
	return json.Unmarshal(raw, out)
}

func (p Pods) List(ctx context.Context) ([]Pod, error) {
	var response struct {
		Items    []Pod `json:"items"`
		Metadata struct {
			Continue string `json:"continue"`
		} `json:"metadata"`
	}
	endpoint := p.Endpoint + "/api/v1/namespaces/" + url.PathEscape(p.Namespace) + "/pods?labelSelector=" + url.QueryEscape(p.Selector)
	if err := getJSON(ctx, p.Client, endpoint, p.Token, &response); err != nil {
		return nil, err
	}
	if response.Items == nil || response.Metadata.Continue != "" {
		return nil, errors.New("incomplete pod inventory")
	}
	return response.Items, nil
}

func (p Pods) Worker(ctx context.Context, slot int) (string, string, error) {
	pods, err := p.List(ctx)
	if err != nil {
		return "", "", err
	}
	return findWorker(pods, p.Container, slot)
}

func findWorker(pods []Pod, container string, slot int) (string, string, error) {
	pair := strconv.Itoa(slot/2*2) + "," + strconv.Itoa(slot/2*2+1)
	var worker, uid string
	for _, pod := range pods {
		if pod.Metadata.Deleted != nil || pod.Metadata.Annotations[SlotAnnotation] != pair {
			continue
		}
		for _, c := range pod.Status.Containers {
			if c.Name != container || c.ID == "" || c.State.Running == nil || c.RestartCount != 0 {
				continue
			}
			if worker != "" || pod.Metadata.Name == "" || pod.Metadata.UID == "" {
				return "", "", ErrAmbiguousOwner
			}
			worker, uid = pod.Metadata.Name+":"+strconv.Itoa(slot), pod.Metadata.UID
		}
	}
	if worker == "" {
		return "", "", ErrNoObservedContainer
	}
	return worker, uid, nil
}

type NodeTermination struct {
	PodUID      string    `json:"pod_uid"`
	ContainerID string    `json:"container_id"`
	Finished    time.Time `json:"finished_at"`
	ExitCode    *int      `json:"exit_code"`
}

func (p Pods) Termination(ctx context.Context, podUID, containerID string) (NodeTermination, error) {
	var result NodeTermination
	if podUID == "" || containerID == "" {
		return result, errors.New("termination requires the original pod UID and container ID")
	}
	query := url.Values{"pod_uid": {podUID}, "container_id": {containerID}}
	err := getJSON(ctx, p.NodeClient, p.NodeEndpoint+"?"+query.Encode(), p.NodeToken, &result)
	if err != nil {
		return result, err
	}
	if result.PodUID != podUID || result.ContainerID != containerID || result.Finished.IsZero() || result.ExitCode == nil {
		return result, errors.New("node termination receipt does not prove this container exited")
	}
	return result, nil
}

type Probe struct {
	Lane   int    `json:"lane"`
	Slot   int    `json:"slot"`
	Worker string `json:"worker_id"`
	PodUID string `json:"pod_uid"`
}

func (p Pods) DirectProbe(ctx context.Context, lane, port int, token string) (Probe, error) {
	var result Probe
	pods, err := p.List(ctx)
	if err != nil {
		return result, err
	}
	worker, uid, err := findWorker(pods, p.Container, lane/2)
	if err != nil {
		return result, err
	}
	for _, pod := range pods {
		if pod.Metadata.UID != uid || net.ParseIP(pod.Status.IP) == nil {
			continue
		}
		endpoint := "http://" + net.JoinHostPort(pod.Status.IP, strconv.Itoa(port)) +
			"/j6/probe?lane=" + strconv.Itoa(lane)
		if err := getJSON(ctx, p.Client, endpoint, token, &result); err != nil {
			return result, err
		}
		if result.Lane != lane || result.Slot != lane/2 || result.Worker != worker {
			return result, errors.New("direct readiness probe routed to the wrong slot")
		}
		result.PodUID = uid
		return result, nil
	}
	return result, errors.New("direct slot has no observed pod IP")
}
