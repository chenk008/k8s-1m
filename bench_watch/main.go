package main

import (
	"context"
	"flag"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
)

func main() {
	// Define a string variable bound to a flag
	kubeconfig := "/Users/chenkang/Documents/my-aliyun-tool/probe-test.yaml"
	flag.StringVar(&kubeconfig, "kubeconfig", kubeconfig, "kubeconfig path")

	parallel := 1
	flag.IntVar(&parallel, "parallel", parallel, "watch parallel")

	newTransport := false
	flag.BoolVar(&newTransport, "newTransport", newTransport, "new transport for each routine")

	klog.InitFlags(flag.CommandLine)
	flag.Parse()

	wg := sync.WaitGroup{}

	// watch pod
	for routeIndex := 0; routeIndex < parallel; routeIndex++ {
		idx := routeIndex
		wg.Add(1)
		go func() {
			defer func() {
				err := recover()
				if err != nil {
					klog.Error(err)
				}
			}()
			defer wg.Done()
			cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
			if err != nil {
				klog.Error(err)
				return
			}
			if newTransport {
				tlsConfig, err := restclient.TLSConfigFor(cfg)
				if err != nil {
					klog.Errorf("unable to configure TLS for the rest client: %v", err)
					return
				}
				cfg.Transport = utilnet.SetTransportDefaults(&http.Transport{
					Proxy:               http.ProxyFromEnvironment,
					TLSHandshakeTimeout: 10 * time.Second,
					TLSClientConfig:     tlsConfig,
					MaxIdleConnsPerHost: 25,
					DialContext:         cfg.Dial,
				})

				// Zero out all existing TLS options since our new transport enforces them.
				cfg.CertData = nil
				cfg.KeyData = nil
				cfg.CertFile = ""
				cfg.KeyFile = ""
				cfg.CAData = nil
				cfg.CAFile = ""
				cfg.Insecure = false
				cfg.NextProtos = nil
			}
			cfg.AcceptContentTypes = "application/vnd.kubernetes.protobuf"
			cfg.QPS = 100
			cfg.Burst = 200
			clientset, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				klog.Error(err)
				return
			}

			i := 0
			podTime := map[string]string{}
			try := 0
			for {
				try++
				watch, err := clientset.CoreV1().Pods("").Watch(context.TODO(), metav1.ListOptions{
					ResourceVersion: "0",
				})
				if err != nil {
					klog.Error(err)
					return
				}
				for event := range watch.ResultChan() {
					i++
					p := event.Object.(*corev1.Pod)

					if strings.HasPrefix(p.Name, "my-pod-") {
						podTime[p.Name] = p.Annotations["hello"]
					}

					if i%10000 == 0 {
						pt := time.Now().UnixMilli()
						for _, t := range podTime {
							ptm, err := strconv.ParseInt(t, 10, 64)
							if err != nil {
								klog.Error(err)
							}
							if ptm < pt {
								pt = ptm
							}
						}
						klog.Infof("%d:%s count:%d, try:%d", idx, time.UnixMilli(pt), i, try)
					}
				}
			}
		}()

	}

	wg.Wait()
}

