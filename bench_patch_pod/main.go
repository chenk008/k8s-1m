package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
)

func main() {
	kubeconfig := "/Users/chenkang/Documents/my-aliyun-tool/probe-test.yaml"
	if len(os.Args) > 1 {
		kubeconfig = os.Args[1]
	}

	wg := sync.WaitGroup{}

	p := 50

	for i := 0; i < p; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
			if err != nil {
				klog.Error(err)
				return
			}
			cfg.AcceptContentTypes = "application/vnd.kubernetes.protobuf"
			cfg.QPS = 100
			cfg.Burst = 200
			clientset, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				klog.Error(err)
				return
			}

			// create the clientset
			pod := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("my-pod-%d", idx),
					Namespace: "default",
					Annotations: map[string]string{
						"a": "b",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						corev1.Container{
							Name:  "www",
							Image: "nginx",
						},
					},
				},
			}

			// create pod
			_, err = clientset.CoreV1().Pods(metav1.NamespaceDefault).Create(context.TODO(), &pod, metav1.CreateOptions{})
			if err != nil && !apierrors.IsAlreadyExists(err) {

				panic(err)
			}

			// patch pod
			klog.Infof("start: %d, data:%v", idx, time.Now())
			for j := 0; j < 100000; j++ {
				// update label
				labels := pod.Annotations
				labels["hello"] = fmt.Sprintf("%d", time.Now().UnixMilli())
				patchData := map[string]interface{}{"metadata": map[string]map[string]string{"annotations": labels}}
				playLoadBytes, _ := json.Marshal(patchData)
				_, err := clientset.CoreV1().Pods(metav1.NamespaceDefault).Patch(context.TODO(), pod.Name, types.StrategicMergePatchType,
					playLoadBytes, metav1.PatchOptions{})
				if err != nil {
					klog.Error(err)
					if apierrors.IsNotFound(err) {
						_, err = clientset.CoreV1().Pods(metav1.NamespaceDefault).Create(context.TODO(), &pod, metav1.CreateOptions{})
						if err != nil && !apierrors.IsAlreadyExists(err) {

							panic(err)
						}
					}
				}

			}
		}()
	}

	wg.Wait()
}

