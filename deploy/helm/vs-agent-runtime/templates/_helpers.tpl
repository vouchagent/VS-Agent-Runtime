{{- define "vsrt.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "vsrt.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "vsrt.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "vsrt.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* Selector labels. Call with (dict "ctx" . "component" "api"). */}}
{{- define "vsrt.selectorLabels" -}}
app.kubernetes.io/name: {{ include "vsrt.name" .ctx }}
app.kubernetes.io/instance: {{ .ctx.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "vsrt.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "vsrt.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "vsrt.image" -}}
{{- printf "%s:%s" (required "image.repository is required" .Values.image.repository) (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/* Environment every process needs: the store's address and the pool size. */}}
{{- define "vsrt.commonEnv" -}}
- name: VSRT_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ required "database.existingSecret is required: the name of a Secret that holds the database address" .Values.database.existingSecret }}
      key: {{ .Values.database.key }}
{{- if .Values.database.poolSize }}
- name: VSRT_POOL_SIZE
  value: {{ .Values.database.poolSize | quote }}
{{- end }}
{{- with .Values.env }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/* The address KEDA reads the counts from. */}}
{{- define "vsrt.countsUrl" -}}
{{- if .Values.autoscaling.keda.url }}
{{- .Values.autoscaling.keda.url }}
{{- else }}
{{- printf "http://%s-api.%s.svc:%v/v1/counts" (include "vsrt.fullname" .) .Release.Namespace .Values.service.port }}
{{- end }}
{{- end }}
