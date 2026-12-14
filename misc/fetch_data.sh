#!/bin/sh
# Copy data from the pvc-pic volume to the local machine.
# By default pulls data produced by the ML task (/data/ml to ./pic-data).
#
# usage: misc/fetch_data.sh [PATH_IN_PVC [LOCAL_DIR]]
#   PATH_IN_PVC  file or directory, relative to the volume root (default: ml)
#   LOCAL_DIR    where to extract it (default: ./pic-data)

set -eu

SRC=${1:-ml}
DEST=${2:-./pic-data}
NS=airflow
PVC=pvc-pic
IMAGE=gabinsc/sputnipic:with-ml
POD=pic-fetch-$(date +%s)

cleanup() {
    echo "deleting pod $POD"
    kubectl -n "$NS" delete pod "$POD" --wait=false --ignore-not-found >/dev/null
}
trap cleanup EXIT INT TERM

echo "creating pod $POD"
kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $POD
spec:
  restartPolicy: Never
  containers:
  - name: fetch
    image: $IMAGE
    command: ["sleep", "3600"]
    volumeMounts:
    - name: data
      mountPath: /data
  volumes:
  - name: data
    persistentVolumeClaim:
      claimName: $PVC
EOF

kubectl -n "$NS" wait --for=condition=Ready "pod/$POD" --timeout=180s >/dev/null

mkdir -p "$DEST"
echo "copying /data/$SRC to $DEST/"
kubectl -n "$NS" cp "$POD:/data/$SRC" "$DEST/$SRC"

echo "done:"
du -sh "$DEST/$SRC"