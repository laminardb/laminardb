{{/*
Expand the name of the chart.
*/}}
{{- define "laminardb.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "laminardb.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "laminardb.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "laminardb.labels" -}}
helm.sh/chart: {{ include "laminardb.chart" . }}
{{ include "laminardb.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "laminardb.selectorLabels" -}}
app.kubernetes.io/name: {{ include "laminardb.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name.
*/}}
{{- define "laminardb.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "laminardb.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Config checksum annotation for rolling updates on config changes.
*/}}
{{- define "laminardb.configChecksum" -}}
checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
{{- end }}

{{/*
Determine if we should use StatefulSet (instead of Deployment).
Use StatefulSet when checkpoint persistence is enabled or cluster mode is active.
*/}}
{{- define "laminardb.useStatefulSet" -}}
{{- if or .Values.persistence.checkpoints.enabled (eq .Values.laminardb.mode "cluster") }}
true
{{- end }}
{{- end }}

{{/*
Image reference with tag.
*/}}
{{- define "laminardb.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag }}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}

{{/*
Headless service name for cluster mode discovery.
*/}}
{{- define "laminardb.headlessServiceName" -}}
{{- printf "%s-headless" (include "laminardb.fullname" .) }}
{{- end }}

{{/*
Name of a process function's worker container and of its socket's directory. A container name has at
most 63 characters and cannot end in a dash, so an output that breaks either rule gets a digest.
*/}}
{{- define "laminardb.processWorkerName" -}}
{{- $name := printf "worker-%s" (.output | lower | replace "_" "-") }}
{{- if or (gt (len $name) 63) (hasSuffix "-" $name) }}
{{- $name = printf "%s-%s" ($name | trunc 54 | trimSuffix "-") (.output | sha256sum | trunc 8) }}
{{- end }}
{{- $name }}
{{- end }}

{{/*
Socket of a process function's worker. The server and the worker must agree on it.
*/}}
{{- define "laminardb.processEndpoint" -}}
unix:/run/laminardb/{{ include "laminardb.processWorkerName" . }}/worker.sock
{{- end }}

{{/*
Calls that a process function's worker runs at once, for the server and the worker.
*/}}
{{- define "laminardb.processMaxInFlight" -}}
{{ .maxInFlight | default 2 }}
{{- end }}

{{/*
File name of a process function's manifest beside the server's configuration.
*/}}
{{- define "laminardb.processManifest" -}}
{{ .output }}.manifest.json
{{- end }}

{{/*
The init containers of the values, then the process workers.
*/}}
{{- define "laminardb.initContainers" -}}
{{- with .Values.initContainers }}
{{- toYaml . }}
{{- end }}
{{- include "laminardb.processWorkers" . }}
{{- end }}

{{/*
One sidecar for the worker of each process function. Kubernetes starts it before the server, restarts
it alone, and stops it after the server.
*/}}
{{- define "laminardb.processWorkers" -}}
{{- $root := . }}
{{- range .Values.processFunctions }}
{{- $manifest := include "laminardb.processManifest" . }}
{{- $worker := include "laminardb.processWorkerName" . }}
{{- $command := list "laminardb-process-worker"
      "--manifest" (printf "/etc/laminardb/%s" $manifest)
      "--handler-file" (.handlerFile | default "handler.py")
      "--bind" (include "laminardb.processEndpoint" .)
      "--max-in-flight" (include "laminardb.processMaxInFlight" .) }}
- name: {{ $worker }}
  image: {{ required "processFunctions[].image must name the image with the handler" .image | quote }}
  imagePullPolicy: {{ $root.Values.image.pullPolicy }}
  restartPolicy: Always
  securityContext:
    {{- toYaml $root.Values.securityContext | nindent 4 }}
  command: {{ $command | toJson }}
  startupProbe:
    exec:
      command: {{ append $command "--check" | toJson }}
    periodSeconds: 2
    timeoutSeconds: 10
    failureThreshold: 60
  livenessProbe:
    exec:
      command: {{ append $command "--check" | toJson }}
    # The check waits for a free call slot, and a call takes 30 seconds at most.
    periodSeconds: 30
    timeoutSeconds: 35
    failureThreshold: 2
    # A worker that is stuck does not stop by itself, and the pod's own grace period is long.
    terminationGracePeriodSeconds: 10
  {{- with .resources }}
  resources:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .env }}
  env:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .envFrom }}
  envFrom:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  volumeMounts:
    # Only its own socket: a worker could take the place of another one.
    - name: process-sockets
      mountPath: /run/laminardb/{{ $worker }}
      subPath: {{ $worker }}
    # Only its own manifest: the server's configuration may hold credentials.
    - name: config
      mountPath: /etc/laminardb/{{ $manifest }}
      subPath: {{ $manifest }}
      readOnly: true
    - name: tmp
      mountPath: /tmp
      subPath: {{ $worker }}
    # Kubernetes mounts the pod's API token here in every container that has no mount of its own.
    - name: tmp
      mountPath: /var/run/secrets/kubernetes.io/serviceaccount
      subPath: no-api-token
      readOnly: true
{{- end }}
{{- end }}
