.. _config_udp_listener_filters_dynamic_modules:

Dynamic Modules
===============

* :ref:`v3 API reference <envoy_v3_api_msg_extensions.filters.udp.dynamic_modules.v3.DynamicModuleUdpListenerFilter>`

The Dynamic Modules UDP listener filter allows you to write UDP listener filters in a dynamic module.
This can be used to implement custom UDP handling logic, such as:

*   Inspecting UDP datagrams.
*   Modifying UDP datagrams.
*   Dropping UDP datagrams.
*   Sending responses directly from the filter (e.g., for DNS).

For more details on dynamic modules, see the :ref:`architecture overview <arch_overview_dynamic_modules>`.

Session access logs
-------------------

The module tracks its own sessions and decides when to submit snapshots, even if it receives
traffic on its own socket. Envoy does not log individual datagrams automatically.

Configure :ref:`access_log <envoy_v3_api_field_extensions.filters.udp.dynamic_modules.v3.DynamicModuleUdpListenerFilter.access_log>`
on the UDP listener filter to enable logging. This example writes rejected and completed sessions
to stdout as JSON. Remove the ``filter`` to include admission and periodic records too.

.. code-block:: yaml

  listener_filters:
  - name: envoy.filters.udp_listener.dynamic_modules
    typed_config:
      "@type": type.googleapis.com/envoy.extensions.filters.udp.dynamic_modules.v3.DynamicModuleUdpListenerFilter
      dynamic_module_config:
        name: my_module
        do_not_close: true
      filter_name: my_udp_filter
      filter_config:
        "@type": type.googleapis.com/google.protobuf.StringValue
        value: "my_config"
      access_log:
      - name: envoy.access_loggers.stdout
        filter:
          log_type_filter:
            types: [UdpSessionEnd]
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StdoutAccessLog
          log_format:
            json_format:
              event: "%ACCESS_LOG_TYPE%"
              start: "%START_TIME%"
              duration_ms: "%DURATION%"
              local: "%DOWNSTREAM_LOCAL_ADDRESS%"
              peer: "%DOWNSTREAM_REMOTE_ADDRESS%"
              received: "%BYTES_RECEIVED%"
              sent: "%BYTES_SENT%"
              code: "%RESPONSE_CODE%"
              details: "%RESPONSE_CODE_DETAILS%"
              outcome: "%DYNAMIC_METADATA(envoy.filters.udp_listener.dynamic_modules:outcome)%"

In Go, retain the :repo:`shared.UdpListenerFilterConfigHandle
<source/extensions/dynamic_modules/sdk/go/shared/udp_listener_base.go>` passed to
``UdpListenerFilterConfigFactory.Create``. A session goroutine can use that handle to report a
rejection outside ``OnData``.

.. code-block:: go

  func logRejection(handle shared.UdpListenerFilterConfigHandle, start time.Time) bool {
      return handle.EmitAccessLog(shared.UdpListenerAccessLogRecord{
          LogType:             shared.UdpListenerAccessLogEnd,
          LocalAddress:        "192.0.2.1:443",
          RemoteAddress:       "192.0.2.2:54321",
          StartTime:           start,
          Duration:            time.Since(start),
          BytesReceived:       128,
          BytesSent:           32,
          ResponseCode:        403,
          ResponseCodeDetails: "policy_denied",
          DynamicMetadata:     map[string]any{"outcome": "rejected"},
      })
  }

Use ``UdpListenerAccessLogStart`` for admission (``DownstreamStart``), ``UdpListenerAccessLogPeriodic``
for updates (``UdpPeriodic``) and ``UdpListenerAccessLogEnd`` for rejection or termination
(``UdpSessionEnd``). Supply numeric IP addresses with ports, cumulative downstream byte counts
and elapsed time since the session began. Leave the response code at zero if the protocol has no
status code. Envoy exposes ``DynamicMetadata`` under ``envoy.filters.udp_listener.dynamic_modules``.
HTTP headers, TLS information and upstream connection details are unavailable. Keep credentials
and other secrets out of the record, including its metadata.

Envoy copies the snapshot before ``EmitAccessLog`` returns and runs the configured
:ref:`access loggers and filters <config_access_log>` on the main thread. A return value of
``true`` means the snapshot was queued. The call returns ``false`` if logging is disabled, the record
is invalid or the configuration has been destroyed. When a listener update retires the old
configuration, pending records may be dropped. They never go to the new configuration's loggers.
Each call queues one snapshot, so limit the frequency of periodic updates. Stop background tasks
before unloading a module. A logging handle does not keep its shared library loaded.
