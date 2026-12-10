{{- define "batch-gateway.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "batch-gateway.fullname" -}}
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

{{- define "batch-gateway.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "batch-gateway.selectorLabels" -}}
app.kubernetes.io/name: {{ include "batch-gateway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "batch-gateway.labels" -}}
helm.sh/chart: {{ include "batch-gateway.chart" . }}
{{ include "batch-gateway.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "batch-gateway.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) }}
{{- end }}
{{- end }}

{{- define "batch-gateway.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "batch-gateway.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
The enabled entries of .Values.deployments as JSON, after checking that each
lists roles and that no role runs in two Deployments. values.schema.json
checks the role names.
*/}}
{{- define "batch-gateway.deployments" -}}
{{- if hasKey .Values.config "roles" }}
{{- fail "config.roles is set from deployments.<name>.roles; remove it from config" }}
{{- end }}
{{- $enabled := dict }}
{{- $owner := dict }}
{{- range $name, $deployment := .Values.deployments }}
{{- if and $deployment $deployment.enabled }}
{{- if not $deployment.roles }}
{{- fail (printf "deployments.%s.roles must list at least one of api, worker, gc" $name) }}
{{- end }}
{{- range $role := $deployment.roles }}
{{- if hasKey $owner $role }}
{{- fail (printf "role %s is in both deployments.%s and deployments.%s" $role (get $owner $role) $name) }}
{{- end }}
{{- $_ := set $owner $role $name }}
{{- end }}
{{- $_ := set $enabled $name $deployment }}
{{- end }}
{{- end }}
{{- if not $enabled }}
{{- fail "no entry of deployments is enabled" }}
{{- end }}
{{- toJson $enabled }}
{{- end }}

{{- define "batch-gateway.hasApi" -}}
{{- range $name, $deployment := include "batch-gateway.deployments" . | fromJson }}
{{- if has "api" $deployment.roles }}true{{ end }}
{{- end }}
{{- end }}

{{/* The port of a host:port listen address. Takes (dict "listen" "field"). */}}
{{- define "batch-gateway.listenPort" -}}
{{- $port := regexFind ":[0-9]+$" (toString .listen) | trimPrefix ":" }}
{{- if or (not $port) (eq $port "0") }}
{{- fail (printf "%s must be host:port with a fixed port, got %q" .field (toString .listen)) }}
{{- end }}
{{- $port }}
{{- end }}

{{- define "batch-gateway.apiPort" -}}
{{- include "batch-gateway.listenPort" (dict "listen" (dig "api" "listen" "0.0.0.0:8000" .Values.config) "field" "config.api.listen") }}
{{- end }}

{{- define "batch-gateway.observabilityPort" -}}
{{- include "batch-gateway.listenPort" (dict "listen" (dig "observability" "listen" "0.0.0.0:9090" .Values.config) "field" "config.observability.listen") }}
{{- end }}

{{/*
Secret overrides delivered as files, as JSON: VARIABLE to {secretName, key}.
devSecrets entries come from the chart-created Secret. values.schema.json
checks the variable names and references.
*/}}
{{- define "batch-gateway.secretFiles" -}}
{{- $files := dict }}
{{- range $variable, $ref := .Values.secretFiles }}
{{- $_ := set $files $variable (dict "secretName" $ref.secretName "key" $ref.key) }}
{{- end }}
{{- range $variable, $value := .Values.devSecrets }}
{{- if hasKey $files $variable }}
{{- fail (printf "%s is in both secretFiles and devSecrets" $variable) }}
{{- end }}
{{- $_ := set $files $variable (dict "secretName" (printf "%s-dev" (include "batch-gateway.fullname" $)) "key" $variable) }}
{{- end }}
{{- toJson $files }}
{{- end }}

{{/*
The Secret mounted as the proxy token into Deployments running the api role,
or empty. Fails when the token is also delivered through secretFiles or
devSecrets.
*/}}
{{- define "batch-gateway.proxyTokenSecretName" -}}
{{- if .Values.proxyToken.secretName }}
{{- if or (hasKey .Values.secretFiles "BATCH_GATEWAY_PROXY_TOKEN") (hasKey .Values.devSecrets "BATCH_GATEWAY_PROXY_TOKEN") }}
{{- fail "set one of proxyToken.secretName and BATCH_GATEWAY_PROXY_TOKEN in secretFiles or devSecrets" }}
{{- end }}
{{- .Values.proxyToken.secretName }}
{{- end }}
{{- end }}

{{/* Whether the observability listener serves TLS, so probes use HTTPS. */}}
{{- define "batch-gateway.probeScheme" -}}
{{- if dig "observability" "tls" nil .Values.config }}HTTPS{{ else }}HTTP{{ end }}
{{- end }}

{{- define "batch-gateway.sealingSecretName" -}}
{{- if and .Values.sealing.secretName .Values.sealing.devKeys }}
{{- fail "set one of sealing.secretName and sealing.devKeys" }}
{{- end }}
{{- if .Values.sealing.secretName }}
{{- .Values.sealing.secretName }}
{{- else if .Values.sealing.devKeys }}
{{- printf "%s-sealing" (include "batch-gateway.fullname" .) }}
{{- end }}
{{- end }}

{{/* Takes (dict "root" $ "name" name "deployment" entry). */}}
{{- define "batch-gateway.componentName" -}}
{{- printf "%s-%s" (include "batch-gateway.fullname" .root) .name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The config file of Deployment entry `name`: config with roles set from the
entry, compat set from compat when that is not empty and, when an OTLP
endpoint is configured, a tracing section from tracing with each key the
entry's tracing sets replaced whole.
Takes (dict "root" $ "name" name "deployment" entry).
*/}}
{{- define "batch-gateway.configDocument" -}}
{{- $config := deepCopy .root.Values.config }}
{{- $_ := set $config "roles" .deployment.roles }}
{{- if .root.Values.compat }}
{{- if hasKey .root.Values.config "compat" }}
{{- fail "config.compat is set from compat; remove it from config" }}
{{- end }}
{{- $_ := set $config "compat" .root.Values.compat }}
{{- end }}
{{- $tracing := deepCopy (.root.Values.tracing | default dict) }}
{{- range $key, $value := .deployment.tracing | default dict }}
{{- $_ := set $tracing $key $value }}
{{- end }}
{{- if $tracing.otlpEndpoint }}
{{- if hasKey .root.Values.config "tracing" }}
{{- fail "config.tracing is set from tracing and deployments.<name>.tracing; remove it from config" }}
{{- end }}
{{- $serviceName := $tracing.serviceName | default (printf "%s-%s" ($tracing.serviceNamePrefix | default "batch-gateway") .name) }}
{{- $_ := set $config "tracing" (dict "otlp_endpoint" $tracing.otlpEndpoint "service_name" $serviceName "sampler" ($tracing.sampler | default (dict "kind" "always_on"))) }}
{{- end }}
{{- toYaml $config }}
{{- end }}

{{/* Takes (dict "root" $ "deployment" entry). */}}
{{- define "batch-gateway.preStopSleepSeconds" -}}
{{- if has "api" .deployment.roles }}
{{- if hasKey .deployment "preStopSleepSeconds" }}
{{- int .deployment.preStopSleepSeconds }}
{{- else }}
{{- int .root.Values.preStopSleepSeconds }}
{{- end }}
{{- else }}0{{- end }}
{{- end }}

{{/* Takes (dict "root" $ "deployment" entry). */}}
{{- define "batch-gateway.terminationGracePeriodSeconds" -}}
{{- if and (hasKey .deployment "terminationGracePeriodSeconds") (not (kindIs "invalid" .deployment.terminationGracePeriodSeconds)) }}
{{- int .deployment.terminationGracePeriodSeconds }}
{{- else if not (kindIs "invalid" .root.Values.terminationGracePeriodSeconds) }}
{{- int .root.Values.terminationGracePeriodSeconds }}
{{- else }}
{{- $shutdown := dig "api" "shutdown_timeout" 30 .root.Values.config }}
{{- add (include "batch-gateway.preStopSleepSeconds" .) $shutdown 15 }}
{{- end }}
{{- end }}
