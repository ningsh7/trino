/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.maxcompute;

import com.aliyun.odps.Odps;
import com.aliyun.odps.OdpsException;
import com.aliyun.odps.PartitionSpec;
import com.aliyun.odps.account.AliyunAccount;
import com.aliyun.odps.tunnel.Configuration;
import com.aliyun.odps.tunnel.TableTunnel;
import com.google.inject.Inject;
import io.trino.plugin.base.audit.RemoteOperationAuditScope;
import io.trino.plugin.base.audit.RemoteOperationAuditTarget;
import io.trino.plugin.base.audit.RemoteOperationAuditor;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.Operation.METADATA;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.Operation.OPEN_READ;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.Operation.PLAN_SPLITS;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.Protocol.MAXCOMPUTE_SERVICE;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.Protocol.MAXCOMPUTE_TUNNEL;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.StatementKind.METADATA_METHOD;
import static io.trino.plugin.base.audit.RemoteOperationAuditEvent.StatementKind.NONE;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_INVALID_SESSION;
import static io.trino.plugin.maxcompute.MaxComputeErrorCode.MAXCOMPUTE_REMOTE_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static java.util.concurrent.TimeUnit.SECONDS;

final class MaxComputeClient
{
    private final MaxComputeConfig config;
    private final RemoteOperationAuditor auditor;

    @Inject
    MaxComputeClient(MaxComputeConfig config, RemoteOperationAuditor auditor)
    {
        this.config = config;
        this.auditor = auditor;
        if (auditor.isEnabled() && (config.getIdentityLabel() == null || !config.getIdentityLabel().matches("[a-zA-Z0-9_.@-]{1,128}") ||
                config.getIdentityLabel().equals(config.getAccessId()) || config.getIdentityLabel().equals(config.getAccessKey()))) {
            throw new IllegalArgumentException("Set maxcompute.identity-label to a non-secret account alias when auditing is enabled");
        }
    }

    Odps service()
    {
        Odps odps = new Odps(new AliyunAccount(config.getAccessId(), config.getAccessKey()));
        odps.setEndpoint(config.getEndpoint().toString());
        odps.setDefaultProject(config.getProject());
        odps.getRestClient().setConnectTimeout((int) Math.ceil(config.getConnectTimeout().getValue(SECONDS)));
        odps.getRestClient().setReadTimeout((int) Math.ceil(config.getReadTimeout().getValue(SECONDS)));
        odps.getRestClient().setRetryTimes(0);
        return odps;
    }

    TableTunnel.DownloadSession download(MaxComputeTable table, List<String> values, Optional<String> restore)
            throws OdpsException
    {
        var keys = table.keys();
        if (!config.getProject().equals(table.project()) || keys.size() != values.size()) {
            throw new IllegalArgumentException("Invalid table or partition");
        }
        Odps odps = service();
        Configuration configuration = new Configuration(odps);
        configuration.setSocketConnectTimeout(odps.getRestClient().getConnectTimeout());
        configuration.setSocketTimeout(odps.getRestClient().getReadTimeout());
        configuration.setSocketRetryTimes(0);
        TableTunnel tunnel = new TableTunnel(odps, configuration);
        if (config.getTunnelEndpoint() != null) {
            tunnel.setEndpoint(config.getTunnelEndpoint().toString());
        }
        var builder = tunnel.buildDownloadSession(table.project(), table.name());
        if (!keys.isEmpty()) {
            PartitionSpec spec = new PartitionSpec();
            for (int i = 0; i < keys.size(); i++) {
                String value = values.get(i);
                if (!value.matches("[\\p{L}\\p{N}_.:+-]+")) {
                    throw new TrinoException(NOT_SUPPORTED, "Unsupported partition encoding");
                }
                spec.set(keys.get(i).name(), value);
            }
            builder.setPartitionSpec(spec);
        }
        restore.ifPresent(builder::setDownloadId);
        var download = builder.build();
        if (download.getId() == null || download.getId().isBlank() || download.getRecordCount() < 0 ||
                restore.isPresent() && !restore.get().equals(download.getId()) ||
                !table.schemaHash().equals(MaxComputeTable.fingerprint(download.getSchema()))) {
            throw new TrinoException(MAXCOMPUTE_INVALID_SESSION, "Invalid MaxCompute session or changed schema");
        }
        return download;
    }

    RemoteOperationAuditScope metadata(ConnectorSession session, String method)
    {
        return auditor.begin(auditor.context(session),
                () -> new RemoteOperationAuditTarget(MAXCOMPUTE_SERVICE, null, config.getIdentityLabel(), config.getProject(), null, config.getEndpoint().toString(), null),
                METADATA,
                METADATA_METHOD,
                method,
                null);
    }

    RemoteOperationAuditScope tunnel(ConnectorSession session, MaxComputeTable table, UUID scan, boolean read)
    {
        return auditor.begin(auditor.context(session),
                () -> new RemoteOperationAuditTarget(
                        MAXCOMPUTE_TUNNEL,
                        scan.toString(),
                        config.getIdentityLabel(),
                        table.project(),
                        null,
                        config.getTunnelEndpoint() == null ? null : config.getTunnelEndpoint().toString(),
                        null),
                read ? OPEN_READ : PLAN_SPLITS,
                NONE,
                (read ? "ReadRange " : "CreateDownloadSession ") + table,
                null);
    }

    static TrinoException failure(String stage, Throwable error)
    {
        if (error instanceof TrinoException trino) {
            return trino;
        }
        Throwable cause = error;
        for (int depth = 0; depth < 10 && cause != null; depth++, cause = cause.getCause()) {
            if (cause instanceof OdpsException odps) {
                Integer status = odps.getStatus();
                boolean denied = Integer.valueOf(403).equals(status) || Integer.valueOf(401).equals(status);
                return new TrinoException(
                        denied ? PERMISSION_DENIED : MAXCOMPUTE_REMOTE_ERROR,
                        "MaxCompute " + stage + " HTTP=" + status + " code=" + safe(odps.getErrorCode()) + " requestId=" + safe(odps.getRequestId()));
            }
        }
        return new TrinoException(MAXCOMPUTE_REMOTE_ERROR, "MaxCompute " + stage + " failed: " + error.getClass().getSimpleName());
    }

    private static String safe(String value)
    {
        return value != null && value.matches("[A-Za-z0-9_.-]{1,100}") ? value : "unknown";
    }
}
