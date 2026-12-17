{{- define "kite.name" -}}{{ .Release.Name | trunc 40 | trimSuffix "-" }}{{- end }}

{{- define "kite.selector" -}}
app.kubernetes.io/name: kite
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "kite.labels" -}}
{{ include "kite.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "kite.image" -}}
{{- with .Values.image -}}
{{- with .registry }}{{ trimSuffix "/" . }}/{{ end }}{{ .repository }}
{{- if .digest }}@{{ .digest }}{{ else }}:{{ .tag | default $.Chart.AppVersion }}{{ end }}
{{- end -}}
{{- end }}

{{/* The image of Kite with PostgreSQL 18 on top. */}}
{{- define "kite.databaseImage" -}}
{{- if .Values.database.image }}{{ .Values.database.image }}{{ else -}}
{{- with .Values.image }}{{ with .registry }}{{ trimSuffix "/" . }}/{{ end }}{{ .repository }}-database:{{ .tag | default $.Chart.AppVersion }}{{ end }}
{{- end }}
{{- end }}

{{- define "kite.account" -}}
{{- .Values.serviceAccount.name | default (include "kite.name" .) }}
{{- end }}

{{/* The worker pods have an identity of their own, which reaches no secret that only serve reads. */}}
{{- define "kite.workerUser" -}}
{{- if and (eq .Values.mode "scaled") (not .Values.database.trial.enabled) }}{{ .Values.database.workerUser | default .Values.database.user }}{{ else }}{{ .Values.database.user }}{{ end -}}
{{- end }}

{{- define "kite.claim" -}}
{{- .Values.storage.existingClaim | default (include "kite.name" .) }}
{{- end }}

{{/* In mode scaled the volume holds the Git repository only; with a Git server each pod keeps a copy of its own. */}}
{{- define "kite.data" -}}
{{- if and (eq .Values.mode "scaled") .Values.repository.remote -}}
{name: data, emptyDir: {sizeLimit: 2Gi}}
{{- else -}}
{name: data, persistentVolumeClaim: {claimName: {{ include "kite.claim" . }}}}
{{- end }}
{{- end }}

{{- define "kite.openshift" -}}
{{- if .Capabilities.APIVersions.Has "security.openshift.io/v1" }}yes{{ end }}
{{- end }}

{{/* Refuses what would lose data or does not fit together. */}}
{{- define "kite.check" -}}
{{- $v := .Values -}}
{{- $facts := .Files.Get "facts.yaml" | fromYaml -}}
{{- if not (has $v.mode (list "single" "scaled")) }}{{ fail "mode must be single or scaled" }}{{ end -}}
{{- if eq $v.mode "scaled" -}}
{{- if or (eq $v.objects.store "local") (eq $v.bus.kind "local") (eq $v.tables.catalog "sqlite") (not $v.database.hosts) -}}
{{- fail "mode scaled needs database.hosts, objects.store, bus.kind kafka and tables.catalog rest: the local ones serve one pod" -}}
{{- end -}}
{{- $single := list -}}
{{- range $facts.state }}{{ if and (not .shared) (not (has .name $v.acceptSingleCopyState)) }}
{{- $single = append $single (printf "%s (%s)" .name .because) }}{{ end }}{{ end -}}
{{- if $single -}}
{{- fail (printf "more than one copy would lose or split what only one copy can keep: %s. Use mode single, or name them in acceptSingleCopyState" (join "; " $single)) -}}
{{- end -}}
{{- $copies := 0 -}}{{/* during an upgrade there are a quarter more */}}
{{- range list $v.serve $v.worker }}{{ $copies = add $copies (ceil (mulf (ternary .autoscaling.max .replicas .autoscaling.enabled) 1.25)) }}{{ end -}}
{{- $each := add (int $v.database.connections) 15 -}}
{{- $needed := add (mul $copies $each) 10 -}}
{{- if and (gt (int $v.database.maxConnections) 0) (gt $needed (int64 $v.database.maxConnections)) -}}
{{- fail (printf "up to %d pods with %d connections each (database.connections and 15 for agents), and 10 for backups and upgrades, need %d, but database.maxConnections is %d" $copies $each $needed (int $v.database.maxConnections)) -}}
{{- end -}}
{{- end -}}
{{- if not $v.tenant }}{{ fail (printf "tenant is missing: what your sign-in puts into the claim %s. Background work serves that tenant only, so with another value people sign in and never see a signal" $v.signIn.tenantClaim) }}{{ end -}}
{{- if not $v.privacy.region }}{{ fail "privacy.region is missing: whose law applies, such as us or eu" }}{{ end -}}
{{- $env := list }}{{ range concat $v.secrets.env $v.secrets.ownerEnv }}{{ $env = append $env .name }}{{ end -}}
{{- range $name, $given := include "kite.references" . | fromYaml }}{{ range $given }}
{{- if not (or (hasPrefix "file:/" .) (regexMatch "^(azure-kv|aws-sm|gcp-sm|azure-key|aws-kms|gcp-kms)://" .) (has . $env)) }}{{/* never what was given */}}
{{- fail (printf "%s has to say where the secret is kept: a name of secrets.env, file:/mnt/secrets/<name>, or a place in a vault. If the secret itself was written there, replace it: it may be in a history by now" $name) }}
{{- end }}{{ end }}{{ end -}}
{{- if $v.database.trial.enabled -}}
{{- if or $v.ingress.enabled $v.route.enabled $v.network.ingressFrom }}{{ fail "a trial has no sign-in: whoever reaches it may do everything. It is for port-forward only, so leave out ingress, route and network.ingressFrom, or install with a database and signIn" }}{{ end -}}
{{- else -}}
{{- if not $v.database.hosts }}{{ fail "database.hosts is missing: the audit log of an installation needs PostgreSQL" }}{{ end -}}
{{- if or (not $v.audit.store) (eq $v.audit.store "local") (not $v.audit.url) }}{{ fail "audit.store and audit.url are missing: a bucket of its own for the checkpoints of the audit log" }}{{ end -}}
{{- if eq (trimSuffix "/" $v.audit.url) (trimSuffix "/" $v.objects.url) }}{{ fail "audit.url must be another bucket than objects.url" }}{{ end -}}
{{- range $name := list "issuer" "audience" "jwksUrl" }}{{ if not (index $v.signIn $name) }}{{ fail (printf "signIn.%s is missing" $name) }}{{ end }}{{ end -}}
{{- range $name, $_ := $facts.keys }}{{ if not (index $v.keys $name) }}{{ fail (printf "keys.%s is missing: a reference to a secret that %s" $name .what) }}{{ end }}{{ end -}}
{{- if and $v.backup.enabled (eq $v.database.auth "password") (not $v.backup.password) }}{{ fail "backup.password is missing: backups sign in to the database as the role backup.user" }}{{ end -}}
{{- if and (or $v.ingress.enabled $v.route.enabled) (not $v.network.trustedProxies) }}{{ fail "network.trustedProxies is missing: the addresses of your ingress, which says who calls. Without them all callers share one limit" }}{{ end -}}
{{- if and (regexMatch "^(ssh|git[+]ssh)://|^[^/]+@[^/]+:" $v.repository.remote) (not (and $v.repository.sshKey $v.repository.knownHosts)) }}{{ fail "repository.sshKey and repository.knownHosts are missing: the key Kite signs in with, and the one by which it knows the server" }}{{ end -}}
{{- if not $v.repository.remote }}{{ fail "repository.remote is missing: the Git server where people read, propose and approve policies and definitions. They approve by signing with git, which needs a server that they reach" }}{{ end -}}
{{- $people := 0 }}{{ range $v.repository.signers }}{{ if .server }}{{ $people = 99 }}{{ else }}{{ $people = add $people 1 }}{{ end }}{{ end -}}
{{- if lt (int $people) (int $v.repository.approvals) }}{{ fail (printf "repository.signers names %d of the %d people that a change of policy needs (repository.approvals). Without them whoever can write the repository, Kite itself included, could change who may see what" (int $people) (int $v.repository.approvals)) }}{{ end -}}
{{- if not (or $v.telemetry.endpoint (eq $v.telemetry.exporter "none")) }}{{ fail "telemetry.endpoint is missing: where metrics and traces go (OTLP). Without it nobody hears that a worker stands still; set telemetry.exporter: none to say that you want that" }}{{ end -}}
{{- if not $v.url }}{{ fail "url is missing: where people reach Kite" }}{{ end -}}
{{- end -}}
{{- end }}

{{/* Every value that names the place of a secret. */}}
{{- define "kite.references" -}}
{{- $found := dict -}}
{{- with .Values -}}
{{- range $name, $given := .keys }}{{ $_ := set $found (printf "keys.%s" $name) (kindIs "slice" $given | ternary $given (list $given)) }}{{ end -}}
{{- range $name, $given := dict "database.password" .database.password "database.owner.password" .database.owner.password "backup.password" .backup.password "bus.password" .bus.password "repository.token" .repository.token "repository.sshKey" .repository.sshKey }}{{ $_ := set $found $name (list $given) }}{{ end -}}
{{- range $part, $secrets := dict "objects" .objects.secrets "audit" .audit.secrets "backup" .backup.secrets "tables" .tables.secrets }}{{ range $key, $given := $secrets }}{{ $_ := set $found (printf "%s.secrets.%s" $part $key) (list $given) }}{{ end }}{{ end -}}
{{- end -}}
{{- range $name, $given := $found }}{{ $_ := set $found $name (compact $given) }}{{ end -}}
{{- toYaml $found -}}
{{- end }}

{{/* A value as TOML on one line. */}}
{{- define "kite.toml" -}}
{{- if kindIs "map" . -}}
{ {{- range $i, $k := keys . | sortAlpha }}{{ if $i }}, {{ end }}{{ $k | toJson }} = {{ include "kite.toml" (index $ $k) }}{{ end -}} }
{{- else if kindIs "slice" . -}}
[{{- range $i, $x := . }}{{ if $i }}, {{ end }}{{ include "kite.toml" $x }}{{ end -}}]
{{- else -}}
{{ toJson . }}
{{- end -}}
{{- end }}

{{/* Settings as environment variables: KITE__<SECTION>__<KEY>. A table with other than plain names stays a table. */}}
{{- define "kite.flat" -}}
{{- $path := .path -}}
{{- range $k := keys .of | sortAlpha }}
{{- $x := index $.of $k -}}
{{- $name := printf "%s__%s" $path (upper $k) -}}
{{- $plain := kindIs "map" $x -}}
{{- if $plain }}{{ if not $x }}{{ $plain = false }}{{ end }}{{ range $key, $_ := $x }}{{ if not (regexMatch "^[a-z][a-z0-9_]*$" $key) }}{{ $plain = false }}{{ end }}{{ end }}{{ end -}}
{{- if $plain }}
{{- include "kite.flat" (dict "path" $name "of" $x) }}
{{- else }}
- {name: {{ $name }}, value: {{ include "kite.toml" $x | quote }}}
{{- end }}
{{- end }}
{{- end }}

{{/* All settings that follow from the values, as a tree. */}}
{{- define "kite.settings" -}}
{{- $v := .Values -}}
{{- $trial := $v.database.trial.enabled -}}
{{- $s := dict
  "kite" (dict "env" (ternary "dev" "prod" $trial) "default_tenant" $v.tenant "tenants" (uniq (prepend $v.tenants $v.tenant)))
  "adapters" (dict "blob" $v.objects.store "bus" $v.bus.kind "auth" (ternary "dev" "oidc" $trial))
  "workers" (dict "grace_s" 25)
  "privacy" (dict "region" $v.privacy.region "master_key" (ternary "file:/mnt/trial/privacy-key" $v.keys.privacy $trial))
  "governance" (dict "ledger" "postgres" "signing_key_env" (ternary "file:/mnt/trial/audit-key" $v.keys.audit $trial))
  "audit" (ternary (dict "store" $v.audit.store "url" $v.audit.url "options" $v.audit.options "secrets" $v.audit.secrets) (dict "store" "") (not (empty $v.audit.store))) -}}{{/* in a trial beside the objects, so that backups have it */}}
{{- if eq $v.audit.store "s3" }}{{/* a bucket with object lock takes nothing without a checksum */}}
{{- $_ := set $s.audit "options" (merge (deepCopy $v.audit.options) (dict "checksum_algorithm" "SHA256")) -}}
{{- end -}}
{{- $_ := set $s "notify" dict -}}{{/* there also when url is missing, so that kite.check can say so */}}
{{- with $v.url }}{{ range $name := list "notify" "onboarding" "lineage" }}{{ $_ := set $s $name (dict "public_url" $v.url) }}{{ end }}{{ end -}}
{{- with $v.keys.privacyEarlier }}{{ $_ := set $s.privacy "earlier_master_keys" . }}{{ end -}}
{{- $_ := set $s.adapters "state" "postgres" -}}
{{- if $trial -}}
{{- $_ := set $s "postgres" (dict "hosts" (list (printf "%s-database:5432" (include "kite.name" .))) "database" "kite" "user" "kite" "tls" "off" "password_env" "file:/mnt/trial/password" "idle_s" $v.database.idleSeconds) -}}
{{- else -}}
{{- with $v.database -}}
{{- $db := dict "hosts" .hosts "database" .name "user" .user "auth" .auth "tls" .tls "connections" .connections "idle_s" .idleSeconds -}}
{{- with .password }}{{ $_ := set $db "password_env" . }}{{ end -}}
{{- with .region }}{{ $_ := set $db "region" . }}{{ end -}}
{{- with .ca }}{{ $_ := set $db "ca" . }}{{ end -}}
{{- if .caPem }}{{ $_ := set $db "ca" "/mnt/database-ca/ca.pem" }}{{ end -}}
{{- $_ := set $s "postgres" $db -}}
{{- end -}}
{{- end -}}
{{- if ne $v.objects.store "local" -}}
{{- $_ := set $s "blob" (dict "url" $v.objects.url "options" $v.objects.options "secrets" $v.objects.secrets) -}}
{{- end -}}
{{- if eq $v.bus.kind "kafka" -}}
{{- $kafka := dict "bootstrap_servers" $v.bus.servers "security_protocol" $v.bus.protocol -}}
{{- if eq $v.bus.auth "password" }}{{ $_ := set $kafka "sasl_mechanism" $v.bus.mechanism }}{{ else }}{{ $_ := set $kafka "auth" $v.bus.auth }}{{ end -}}
{{- with $v.bus.region }}{{ $_ := set $kafka "region" . }}{{ end -}}
{{- with $v.bus.username }}{{ $_ := set $kafka "username" . }}{{ end -}}
{{- with $v.bus.password }}{{ $_ := set $kafka "password_env" . }}{{ end -}}
{{- $_ := set $s "kafka" $kafka -}}
{{- end -}}
{{- if eq $v.tables.catalog "rest" -}}
{{- $_ := set $s "iceberg" (dict "catalog" "rest" "uri" $v.tables.uri "warehouse" $v.tables.warehouse "properties" $v.tables.properties "secrets" $v.tables.secrets) -}}
{{- end -}}
{{- $_ := set $s "irstore" (dict) -}}
{{- with $v.repository.signers }}{{ $_ := set $s.irstore "trust" (dict "signers" . "approvals" $v.repository.approvals) }}{{ end -}}
{{- with $v.repository }}{{ if .remote -}}
{{- $_ := set $s.irstore "remote" .remote }}{{ $_ := set $s.irstore "stale_s" (mul 3600 .goOnHours) -}}
{{- with .username }}{{ $_ := set $s.irstore "username" . }}{{ end -}}
{{- with .token }}{{ $_ := set $s.irstore "token" . }}{{ end -}}
{{- with .sshKey }}{{ $_ := set $s.irstore "ssh_key" . }}{{ end -}}
{{- if .knownHosts }}{{ $_ := set $s.irstore "known_hosts" "/mnt/known-hosts/known_hosts" }}{{ end -}}
{{- if and $v.trust.caPem (hasPrefix "https://" .remote) }}{{ $_ := set $s.irstore "ca_bundle" "/mnt/trust/ca.pem" }}{{ end -}}
{{- end }}{{ end -}}
{{- if $v.telemetry.endpoint -}}
{{- $_ := set $s "telemetry" (dict "exporter" "otlp" "endpoint" $v.telemetry.endpoint "sample_ratio" $v.telemetry.sampleRatio) -}}
{{- else -}}
{{- $_ := set $s "telemetry" (dict "exporter" "none") -}}
{{- end -}}
{{- if not $trial -}}
{{- $_ := set $s "mesh" (dict "public_url" $v.url "allowed_hosts" (list (get (urlParse $v.url) "host")) "issuer" $v.signIn.issuer "audience" $v.signIn.audience "jwks_url" $v.signIn.jwksUrl "tenant_claim" $v.signIn.tenantClaim "roles_claim" $v.signIn.rolesClaim "scopes_claim" $v.signIn.scopesClaim "required_scopes" $v.signIn.requiredScopes "mcp_state_keys" $v.keys.calls) -}}
{{- with $v.network.trustedProxies }}{{ $_ := set $s.mesh "trusted_proxies" . }}{{ end -}}
{{- range $name, $given := dict "web_client_id" $v.signIn.web.clientId "web_scopes" $v.signIn.web.scopes "web_connect" $v.signIn.web.connect }}{{ if $given }}{{ $_ := set $s.mesh $name $given }}{{ end }}{{ end -}}
{{- $_ := set $s "identity" (dict "id_secrets" (dict $v.tenant $v.keys.identity)) -}}
{{- $_ := set $s "semantic" (dict "approval_keys" $v.keys.approvals) -}}
{{- $_ := set $s.notify "signing_key" $v.keys.links -}}
{{- $_ := set $s "fabric" (dict "added" (dict "approval_keys" $v.keys.sources)) -}}
{{- end -}}
{{- with $v.sources -}}{{/* what the rules of the network open, so that Kite says at once what would never answer */}}
{{- $added := dict "internal_hosts" .inside "public" .public "closed" (append .closed "$(KUBERNETES_SERVICE_HOST)") -}}
{{- if and $v.network.policies (dig "sources" "enabled" true $v.network.egress) }}{{ $_ := set $added "open_ports" (index (include "kite.ways" $ | fromYaml) "sources" "ports") }}{{ end -}}
{{- $_ := set $s "fabric" (dict "added" (mergeOverwrite $added (dig "fabric" "added" dict $s))) -}}
{{- end -}}
{{- toYaml (mergeOverwrite $s (deepCopy $v.settings)) -}}
{{- end }}

{{/* The environment of a container. `more` is laid over the settings; `owner` adds what only the owner may know. */}}
{{- define "kite.env" -}}
{{- $s := mergeOverwrite (include "kite.settings" .root | fromYaml) (.more | default dict) -}}
{{- $hidden := list -}}
{{- if has (.part | default "") (list "worker" "loader") -}}
{{- $s = mergeOverwrite $s (deepCopy .root.Values.worker.settings) -}}
{{- if eq .part "loader" }}{{ $_ := unset $s.graph "load_at_once" }}{{ end -}}{{/* it follows from the memory of the pod */}}
{{- /* what `kite check` lists for serve alone */}}
{{- $_ := set $s.postgres "user" (include "kite.workerUser" .root) -}}
{{- $sessions := dig "mcp_state_keys" list ($s.mesh | default dict) -}}
{{- $scim := dig "scim" "tokens" dict ($s.auth | default dict) -}}
{{- if $s.mesh }}{{ $_ := unset $s.mesh "mcp_state_keys" }}{{ end -}}
{{- if $s.auth }}{{ $_ := unset $s.auth "scim" }}{{ end -}}
{{- range concat $sessions (values $scim) }}{{ if not (contains (toJson .) (toJson $s)) }}{{ $hidden = append $hidden . }}{{ end }}{{ end -}}
{{- end -}}
{{- include "kite.flat" (dict "path" "KITE" "of" $s) }}
{{- if .root.Values.trust.caPem }}{{/* OpenSSL and Rust; then the libraries that bring a list of their own */}}
{{- range list "SSL_CERT_FILE" "REQUESTS_CA_BUNDLE" "AWS_CA_BUNDLE" "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH" }}
- {name: {{ . }}, value: /mnt/trust/ca.pem}
{{- end }}
{{- end }}
{{- range concat .root.Values.secrets.env (ternary .root.Values.secrets.ownerEnv list (.owner | default false)) }}
{{- if not (has .name $hidden) }}
- {name: {{ .name }}, valueFrom: {secretKeyRef: {name: {{ .secret }}, key: {{ .key }}}}}
{{- end }}
{{- end }}
{{- end }}

{{- define "kite.podSecurity" -}}
runAsNonRoot: true
{{- if not (include "kite.openshift" .) }}
runAsUser: 65532
runAsGroup: 0
fsGroup: 65532
fsGroupChangePolicy: OnRootMismatch
{{- end }}
seccompProfile: {type: RuntimeDefault}
{{- end }}

{{- define "kite.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: {drop: [ALL]}
{{- end }}

{{- define "kite.mounts" -}}
- {name: tmp, mountPath: /tmp}
{{- if .Values.secrets.csiClass }}
- {name: secrets, mountPath: /mnt/secrets, readOnly: true}
{{- end }}
{{- if .Values.database.caPem }}
- {name: database-ca, mountPath: /mnt/database-ca, readOnly: true}
{{- end }}
{{- if .Values.repository.knownHosts }}
- {name: known-hosts, mountPath: /mnt/known-hosts, readOnly: true}
{{- end }}
{{- if .Values.trust.caPem }}
- {name: trust, mountPath: /mnt/trust, readOnly: true}
{{- end }}
{{- if .Values.database.trial.enabled }}
- {name: trial, mountPath: /mnt/trial, readOnly: true}
{{- end }}
{{- end }}

{{- define "kite.volumes" -}}
- {name: tmp, emptyDir: {sizeLimit: 2Gi}}
{{- with .csiClass | default .Values.secrets.csiClass }}
- {name: secrets, csi: {driver: secrets-store.csi.k8s.io, readOnly: true, volumeAttributes: {secretProviderClass: {{ . }}}}}
{{- end }}
{{- if .Values.database.caPem }}
- {name: database-ca, configMap: {name: {{ include "kite.name" . }}-database-ca}}
{{- end }}
{{- if .Values.repository.knownHosts }}
- {name: known-hosts, configMap: {name: {{ include "kite.name" . }}-known-hosts}}
{{- end }}
{{- if .Values.trust.caPem }}
- {name: trust, configMap: {name: {{ include "kite.name" . }}-trust}}
{{- end }}
{{- if .Values.database.trial.enabled }}
- {name: trial, secret: {secretName: {{ include "kite.name" . }}-trial, defaultMode: 0440}}
{{- end }}
{{- end }}

{{- define "kite.placement" -}}
{{- with .Values.image.pullSecrets }}
imagePullSecrets:
{{- range . }}
- {name: {{ . }}}
{{- end }}
{{- end }}
{{- with .Values.nodeSelector }}
nodeSelector: {{ toJson . }}
{{- end }}
{{- with .Values.tolerations }}
tolerations: {{ toJson . }}
{{- end }}
{{- with .Values.priorityClassName }}
priorityClassName: {{ . }}
{{- end }}
{{- end }}

{{/* Signs in to the database as the owner of the tables. */}}
{{- define "kite.ownerSettings" -}}
{{- $s := dict "user" "kite_owner" "password_env" "file:/mnt/trial/owner-password" "failover_s" 120 -}}
{{- if not .Values.database.trial.enabled }}{{ with .Values.database.owner }}
{{- $s = dict "user" .user "auth" .auth }}{{ with .password }}{{ $_ := set $s "password_env" . }}{{ end }}
{{- end }}{{ end -}}
{{- toYaml (dict "postgres" $s) -}}
{{- end }}

{{/* Roles and tables. In a trial the database starts together with Kite, so it runs in front of it; else before it. */}}
{{- define "kite.database" -}}
{{- $v := .Values -}}
{{- $owner := include "kite.ownerSettings" . | fromYaml -}}
{{- $app := list "--app" $v.database.user "--app" (include "kite.workerUser" .) "--app-auth" $v.database.auth -}}
{{- $password := $v.database.password -}}
{{- if $v.database.trial.enabled }}
{{- $app = list "--app" "kite" "--app-auth" "password" -}}
{{- $password = "file:/mnt/trial/password" -}}
{{- end -}}
{{- with $password }}{{ $app = concat $app (list "--app-password" .) }}{{ end -}}
{{- if or $v.upgrade.downtime $v.database.trial.enabled }}{{ $app = append $app "--stopped" }}{{ end }}
{{- if $v.backup.enabled }}{{ $app = concat $app (list "--backup" $v.backup.user) }}
{{- with include "kite.backupPassword" . }}{{ $app = concat $app (list "--backup-password" .) }}{{ end }}
{{- if include "kite.copies" . }}{{ $app = append $app "--copies" }}{{ end }}{{ end -}}
name: database
image: {{ include "kite.image" . }}
imagePullPolicy: {{ $v.image.pullPolicy }}
command: [/opt/python/bin/python3, /app/prepare.py, database]
args: {{ toJson $app }}
env: {{- include "kite.env" (dict "root" . "more" $owner "owner" true) | nindent 2 }}
securityContext: {{- include "kite.containerSecurity" . | nindent 2 }}
resources: {requests: {cpu: 100m, memory: 512Mi}, limits: {memory: 512Mi}}
volumeMounts: {{- include "kite.mounts" . | nindent 2 }}
{{- end }}

{{/* Whether Kite copies the database itself. */}}
{{- define "kite.copies" -}}
{{- if or .Values.database.trial.enabled (eq .Values.database.keptBy "self") }}yes{{ end }}
{{- end }}

{{- define "kite.backupPassword" -}}
{{- if .Values.database.trial.enabled }}file:/mnt/trial/backup-password{{ else }}{{ .Values.backup.password }}{{ end }}
{{- end }}

{{- define "kite.backupSettings" -}}
{{- $v := .Values -}}
{{- $s := dict "backup" (dict "store" $v.backup.store "url" $v.backup.url "options" $v.backup.options "secrets" $v.backup.secrets "every_s" $v.backup.everySeconds "copy_every_h" $v.backup.copyEveryHours "keep_days" $v.backup.keepDays "late_after_s" $v.backup.lateAfterSeconds "path" (ternary "/mnt/backup" "/tmp/backup" (eq $v.backup.store "local")) "work" "/tmp") -}}
{{- $_ := set $s "postgres" (dict "user" $v.backup.user) -}}
{{- with include "kite.backupPassword" . }}{{ $_ := set $s.postgres "password_env" . }}{{ end -}}
{{- toYaml $s -}}
{{- end }}

{{/* Which names of facts.yaml this installation talks to. */}}
{{- define "kite.egressOn" -}}
{{- $v := .Values -}}
{{- $cloud := or (has $v.database.auth (list "azure" "aws" "gcp")) (ne $v.bus.auth "password") (regexMatch "(azure-key|aws-kms|gcp-kms)://" $v.keys.privacy) (and (ne $v.objects.store "local") (not $v.objects.secrets)) -}}
{{- $refs := printf "%s %s %s" (toJson $v.keys) (toJson $v.database) (toJson $v.bus) -}}
dns: true
database: true
audit-store: {{ not (has $v.audit.store (list "" "local")) }}
backup-store: {{ and $v.backup.enabled (ne $v.backup.store "local") }}
objects: {{ ne $v.objects.store "local" }}
bus: {{ eq $v.bus.kind "kafka" }}
git: {{ not (empty $v.repository.remote) }}
catalog: {{ eq $v.tables.catalog "rest" }}
vault: {{ regexMatch "(azure-kv|aws-sm|gcp-sm|azure-key|aws-kms|gcp-kms)://" $refs }}
cloud-identity: {{ or $cloud (regexMatch "(azure-kv|aws-sm|gcp-sm)://" $refs) }}
sign-in: {{ not $v.database.trial.enabled }}
models: {{ not (empty (dig "llm" "providers" dict $v.settings)) }}
telemetry: {{ not (empty $v.telemetry.endpoint) }}
sources: true
messages: {{ or (not (empty (dig "notify" "channels" dict $v.settings))) (not (empty (dig "notify" "systems" dict $v.settings))) }}
feeds: false
{{- end }}

{{/* `host:port` of an address. A port that it does not say follows from its scheme, or is `usual`. */}}
{{- define "kite.place" -}}
{{- $url := urlParse (contains "://" .of | ternary .of (printf "tcp://%s" .of)) -}}
{{- if regexMatch ":[0-9]+$" $url.host }}{{ $url.host }}{{ else }}{{ $url.host }}:{{ index (dict "http" 80 "https" 443 "ssh" 22 "sftp" 22) $url.scheme | default .usual }}{{ end -}}
{{- end }}

{{- define "kite.store" -}}
{{- $bucket := regexFind "//[^/]+" .url | trimPrefix "//" -}}
{{- if .options.endpoint }}{{ include "kite.place" (dict "of" .options.endpoint "usual" 443) }}
{{- else if eq .store "s3" }}{{ $bucket }}.s3.{{ .options.region | default "<region>" }}.amazonaws.com:443
{{- else if eq .store "gcs" }}storage.googleapis.com:443
{{- else if eq .store "azure" }}{{ $bucket }}.blob.core.windows.net:443
{{- end -}}
{{- end }}

{{/* For each name of facts.yaml: the places that the values name, and the ports to open. */}}
{{- define "kite.ways" -}}
{{- $v := .Values -}}
{{- $at := dict "database" list "bus" list "models" list "messages" list "sign-in" list "sources" list "vault" list -}}
{{- $add := list -}}
{{- range $v.database.hosts }}{{ $add = append $add (list "database" . 5432) }}{{ end -}}
{{- range splitList "," $v.bus.servers }}{{ $add = append $add (list "bus" . 9092) }}{{ end -}}
{{- $add = append $add (list "git" $v.repository.remote 22) -}}
{{- $add = append $add (list "catalog" $v.tables.uri 443) -}}
{{- $add = append $add (list "telemetry" $v.telemetry.endpoint 443) -}}
{{- $add = concat $add (list (list "sign-in" $v.signIn.issuer 443) (list "sign-in" $v.signIn.jwksUrl 443)) -}}
{{- range dig "auth" "providers" dict $v.settings }}{{ $add = concat $add (list (list "sign-in" .issuer 443) (list "sign-in" .jwks_url 443)) }}{{ end -}}
{{- range dig "llm" "providers" dict $v.settings }}{{ if ne .enabled false }}
{{- $add = concat $add (list (list "models" .base_url 443) (list "models" .proxy 443)) -}}
{{- if and (eq (.platform | default "") "vertex") (not .base_url) }}{{ $add = append $add (list "models" (printf "%saiplatform.googleapis.com" (ternary "" (printf "%s-" .region) (eq (.region | default "global") "global"))) 443) }}{{ end -}}
{{- if hasPrefix "bedrock" (.platform | default "") }}{{ $add = append $add (list "models" (printf "bedrock-runtime.%s.amazonaws.com" .region) 443) }}{{ end -}}
{{- end }}{{ end -}}
{{- range concat (values (dig "notify" "channels" dict $v.settings)) (values (dig "notify" "systems" dict $v.settings)) }}
{{- $o := .options | default dict -}}
{{- $add = append $add (list "messages" ($o.base_url | default $o.url) 443) -}}
{{- with $o.host }}{{ $add = append $add (list "messages" . ($o.port | default 587)) }}{{ end -}}
{{- end -}}
{{- range $store, $name := dict "objects" "objects" "audit" "audit-store" "backup" "backup-store" }}
{{- with index $v $store }}{{ if not (has .store (list "" "local")) }}{{ $add = append $add (list $name (include "kite.store" .) 443) }}{{ end }}{{ end -}}
{{- end -}}
{{- range include "kite.references" . | fromYaml }}{{ range . }}
{{- $in := regexFind "//[^/]+" . | trimPrefix "//" -}}
{{- $host := index (dict "azure-kv" (printf "%s.vault.azure.net" $in) "azure-key" (printf "%s.vault.azure.net" $in) "aws-sm" (printf "secretsmanager.%s.amazonaws.com" $in) "aws-kms" (printf "kms.%s.amazonaws.com" $in) "gcp-sm" "secretmanager.googleapis.com" "gcp-kms" "cloudkms.googleapis.com") (splitList "://" . | first) -}}
{{- with $host }}{{ $add = append $add (list "vault" . 443) }}{{ end -}}
{{- end }}{{ end -}}
{{- $clouds := printf "%s %s %s" $v.database.auth $v.bus.auth (include "kite.references" .) -}}
{{- if regexMatch "azure" $clouds }}{{ $add = append $add (list "cloud-identity" "login.microsoftonline.com" 443) }}{{ end -}}
{{- if regexMatch "aws" $clouds }}{{ $add = concat $add (list (list "cloud-identity" "http://169.254.170.23" 80) (list "cloud-identity" (printf "sts.%s.amazonaws.com" ($v.database.region | default $v.bus.region | default "<region>")) 443)) }}{{ end -}}
{{- if regexMatch "gcp" $clouds }}{{ $add = append $add (list "cloud-identity" "http://169.254.169.254" 80) }}{{ end -}}
{{- range $add }}{{ if index . 1 }}
{{- $name := index . 0 -}}
{{- $_ := set $at $name (uniq (append (index $at $name | default list) (include "kite.place" (dict "of" (index . 1) "usual" (index . 2))))) -}}
{{- end }}{{ end -}}
{{- $known := (.Files.Get "files/derived.json" | fromJson).connectors -}}
{{- $ports := $v.sources.ports -}}
{{- range $v.sources.connectors }}{{ if not (hasKey $known .) }}{{ fail (printf "sources.connectors names %s, which is no product that Kite connects. They are: %s" . (keys $known | sortAlpha | join ", ")) }}{{ end }}{{ $ports = concat $ports (index $known .) }}{{ end -}}
{{- range $name, $source := dig "fabric" "sources" dict $v.settings }}{{ if ne $source.enabled false }}
{{- $o := $source.options | default dict -}}
{{- $usual := index $known $source.connector | default (list 443) -}}
{{- $ports = concat $ports (ternary $usual (list (int $o.port)) (empty $o.port)) -}}
{{- $where := $o.bootstrap_servers | default $o.host | default $o.url -}}
{{- if and $where (contains "." (toString $where)) }}{{ range splitList "," $where }}
{{- $place := include "kite.place" (dict "of" . "usual" ($o.port | default (first $usual))) -}}
{{- $_ := set $at "sources" (uniq (append (index $at "sources") $place)) -}}
{{- $ports = append $ports (regexFind "[0-9]+$" $place | int) -}}
{{- end }}{{ end -}}
{{- end }}{{ end -}}
{{- $out := dict -}}
{{- range (.Files.Get "facts.yaml" | fromYaml).egress -}}
{{- $own := index $v.network.egress .name | default dict -}}
{{- $places := index $at .name | default list -}}
{{- $found := list }}{{ range $places }}{{ $found = append $found (regexFind "[0-9]+$" . | int) }}{{ end -}}
{{- if eq .name "sources" }}{{ $found = $ports }}{{ end -}}
{{- $chosen := list }}{{ range $own.ports | default $found | default .ports }}{{ $chosen = append $chosen (int .) }}{{ end -}}
{{- $_ := set $out .name (dict "places" $places "ports" (uniq $chosen)) -}}
{{- end -}}
{{- toYaml $out -}}
{{- end }}

{{/* Where sources may be: the networks inside, and the internet without what serves the node. */}}
{{- define "kite.sourcePeers" -}}
{{- $never := list }}{{ range (.Files.Get "facts.yaml" | fromYaml).egress }}{{ $never = concat $never (.never | default list) }}{{ end -}}
{{- $peers := list -}}
{{- $shut := list }}{{ range $.Values.sources.closed }}{{ if regexMatch "^[0-9a-fA-F:.]+/[0-9]+$" . }}{{ $shut = append $shut . }}{{ end }}{{ end -}}
{{- range .Values.sources.inside }}
{{- if regexMatch "^([0-9]{1,3}[.]){3}[0-9]{1,3}$" . }}{{ $peers = append $peers (dict "ipBlock" (dict "cidr" (printf "%s/32" .))) }}
{{- else if regexMatch "^[0-9a-fA-F:.]+/[0-9]+$" . }}{{ $peers = append $peers (dict "ipBlock" (dict "cidr" .)) }}{{ end }}
{{- end -}}
{{- if .Values.sources.public -}}
{{- range $all, $mark := dict "0.0.0.0/0" "." "::/0" ":" }}
{{- $except := list }}{{ range concat $never $shut }}{{ if and (contains $mark .) (eq (contains ":" .) (eq $mark ":")) }}{{ $except = append $except . }}{{ end }}{{ end }}
{{- $peers = append $peers (dict "ipBlock" (dict "cidr" $all "except" $except)) -}}
{{- end -}}
{{- end -}}
{{- if not $peers }}{{ fail "sources.public is false, and sources.inside names no network: a rule of the network needs addresses, such as 10.20.0.0/16, beside the names" }}{{ end -}}
{{- toYaml $peers -}}
{{- end }}

{{/* The names that are left open to any address. */}}
{{- define "kite.open" -}}
{{- $on := include "kite.egressOn" . | fromYaml -}}
{{- $open := list -}}
{{- range (.Files.Get "facts.yaml" | fromYaml).egress -}}
{{- $own := index $.Values.network.egress .name | default dict -}}
{{- $enabled := index $on .name }}{{ if hasKey $own "enabled" }}{{ $enabled = $own.enabled }}{{ end -}}
{{- $anywhere := ternary $.Values.sources.public true (eq .name "sources") | and (not $own.to) }}{{ range $own.to }}{{ if .ipBlock }}{{ if has .ipBlock.cidr (list "0.0.0.0/0" "::/0" "0.0.0.0/1" "128.0.0.0/1") }}{{ $anywhere = true }}{{ end }}{{ end }}{{ end -}}
{{- if and $enabled $anywhere (ne .name "dns") (not (and (eq .name "database") $.Values.database.trial.enabled)) }}{{ $open = append $open .name }}{{ end -}}
{{- end -}}
{{- join ", " $open -}}
{{- end }}

{{/* Whether a part scales by itself. The lag of a topic needs KEDA; without it the number of workers stays as given. */}}
{{- define "kite.autoscaled" -}}
{{- $own := (index .root.Values .part).autoscaling -}}
{{- if $own.enabled }}yes{{ end }}
{{- end }}

{{/* After a restore, before anybody is served: the tables say what their logs say, and nothing of another history. */}}
{{- define "kite.agree" -}}
name: agree
image: {{ include "kite.image" . }}
imagePullPolicy: {{ .Values.image.pullPolicy }}
command: [/opt/python/bin/python3, /app/prepare.py, tables]
env: {{- include "kite.env" (dict "root" .) | nindent 2 }}
securityContext: {{- include "kite.containerSecurity" . | nindent 2 }}
resources: {requests: {cpu: 500m, memory: {{ .Values.restore.memory }}}, limits: {memory: {{ .Values.restore.memory }}}}
volumeMounts: {{- include "kite.mounts" . | nindent 2 }}
{{- end }}

{{/* What a job outside of the pods of Kite has at /var/lib/kite: the real volume where the catalog of the tables is on it. */}}
{{- define "kite.lake" -}}
{{- if or .Values.database.trial.enabled (eq .Values.tables.catalog "sqlite") -}}
{name: data, persistentVolumeClaim: {claimName: {{ include "kite.claim" . }}}}
{{- else -}}
{name: data, emptyDir: {sizeLimit: 1Gi}}
{{- end }}
{{- end }}
