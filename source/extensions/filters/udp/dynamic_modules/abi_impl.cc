// NOLINT(namespace-envoy)
#include "source/extensions/filters/udp/dynamic_modules/abi_impl.h"

#include <limits>

#include "envoy/network/address.h"

#include "source/common/network/socket_impl.h"
#include "source/common/network/utility.h"
#include "source/common/protobuf/protobuf.h"
#include "source/common/protobuf/utility.h"
#include "source/common/stats/utility.h"
#include "source/common/stream_info/stream_info_impl.h"
#include "source/extensions/filters/udp/dynamic_modules/filter.h"

using Envoy::Extensions::DynamicModules::MetricRegistry;
using Envoy::Extensions::UdpFilters::DynamicModules::DynamicModuleUdpListenerFilter;
using Envoy::Extensions::UdpFilters::DynamicModules::DynamicModuleUdpListenerFilterConfig;
using Envoy::Extensions::UdpFilters::DynamicModules::UdpListenerAccessLogs;

namespace {

void fillBufferChunks(const Envoy::Buffer::Instance& buffer,
                      envoy_dynamic_module_type_envoy_buffer* result_buffer_vector) {
  Envoy::Buffer::RawSliceVector raw_slices = buffer.getRawSlices();
  size_t counter = 0;
  for (const auto& slice : raw_slices) {
    result_buffer_vector[counter].ptr = static_cast<char*>(slice.mem_);
    result_buffer_vector[counter].length = slice.len_;
    counter++;
  }
}

// Freeze the reported duration even for intermediate records, without marking them complete.
class SessionStreamInfo : public Envoy::StreamInfo::StreamInfoImpl {
public:
  SessionStreamInfo(Envoy::TimeSource& time_source,
                    const Envoy::Network::ConnectionInfoProviderSharedPtr& addresses,
                    Envoy::SystemTime start, std::chrono::nanoseconds elapsed, bool complete)
      : StreamInfoImpl(time_source, addresses,
                       Envoy::StreamInfo::FilterState::LifeSpan::Connection),
        elapsed_(elapsed) {
    start_time_ = start;
    if (complete) {
      final_time_ = start_time_monotonic_;
    }
    start_time_monotonic_ -= elapsed;
  }

  std::optional<std::chrono::nanoseconds> currentDuration() const override { return elapsed_; }

private:
  const std::chrono::nanoseconds elapsed_;
};

absl::string_view view(envoy_dynamic_module_type_module_buffer buffer) {
  return {buffer.ptr, buffer.length};
}

} // namespace

extern "C" {

envoy_dynamic_module_type_udp_listener_access_logger_module_ptr
envoy_dynamic_module_callback_udp_listener_filter_config_access_logger_new(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr) {
  const auto& logs =
      static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr)->access_logs_;
  return logs ? new UdpListenerAccessLogs::Handle(logs->target_) : nullptr;
}

void envoy_dynamic_module_callback_udp_listener_access_logger_delete(
    envoy_dynamic_module_type_udp_listener_access_logger_module_ptr logger) {
  delete static_cast<UdpListenerAccessLogs::Handle*>(logger);
}

bool envoy_dynamic_module_callback_udp_listener_access_logger_emit(
    envoy_dynamic_module_type_udp_listener_access_logger_module_ptr logger,
    const envoy_dynamic_module_type_udp_listener_access_log_record* record) {
  using Envoy::AccessLog::AccessLogType;
  if (!logger || !record || record->start_time_unix_ns < 0 || record->duration_ns < 0 ||
      record->start_time_unix_ns > std::numeric_limits<int64_t>::max() - record->duration_ns) {
    return false;
  }
  for (const auto buffer : {record->local_address, record->remote_address,
                            record->response_code_details, record->dynamic_metadata_json}) {
    if (buffer.ptr == nullptr && buffer.length != 0) {
      return false;
    }
  }
  AccessLogType type;
  switch (record->log_type) {
  case envoy_dynamic_module_type_access_log_type_DownstreamStart:
    type = AccessLogType::DownstreamStart;
    break;
  case envoy_dynamic_module_type_access_log_type_UdpPeriodic:
    type = AccessLogType::UdpPeriodic;
    break;
  case envoy_dynamic_module_type_access_log_type_UdpSessionEnd:
    type = AccessLogType::UdpSessionEnd;
    break;
  default:
    return false;
  }

  const auto local_address = view(record->local_address);
  const auto remote_address = view(record->remote_address);
  const auto details = view(record->response_code_details);
  if (local_address.find('\0') != absl::string_view::npos ||
      remote_address.find('\0') != absl::string_view::npos ||
      details.find_first_of("\r\n") != absl::string_view::npos) {
    return false;
  }
  auto local =
      Envoy::Network::Utility::parseInternetAddressAndPortNoThrow(std::string(local_address));
  auto remote =
      Envoy::Network::Utility::parseInternetAddressAndPortNoThrow(std::string(remote_address));
  if (!local || !remote) {
    return false;
  }
  Envoy::Protobuf::Struct metadata;
  const auto json = view(record->dynamic_metadata_json);
  if (!json.empty()) {
    const auto first = json.find_first_not_of(" \r\n\t");
    if (first == absl::string_view::npos || json[first] != '{' ||
        !Envoy::MessageUtil::loadFromJsonNoThrow(json, metadata).ok()) {
      return false;
    }
  }

  // No module buffers or config pointers may escape this call.
  const auto& target = *static_cast<UdpListenerAccessLogs::Handle*>(logger);
  return target->post([type, local = std::move(local), remote = std::move(remote),
                       start = std::chrono::nanoseconds(record->start_time_unix_ns),
                       elapsed = std::chrono::nanoseconds(record->duration_ns),
                       received = record->bytes_received, sent = record->bytes_sent,
                       code = record->response_code, details = std::string(details),
                       metadata = std::move(metadata)](const UdpListenerAccessLogs::Loggers& logs) {
    auto addresses = std::make_shared<Envoy::Network::ConnectionInfoSetterImpl>(local, remote);
    SessionStreamInfo info(
        logs.time_source_, addresses,
        Envoy::SystemTime(std::chrono::duration_cast<Envoy::SystemTime::duration>(start)), elapsed,
        type == AccessLogType::UdpSessionEnd);
    info.addBytesReceived(received);
    info.addBytesSent(sent);
    if (code != 0) {
      info.setResponseCode(code);
    }
    if (!details.empty()) {
      info.setResponseCodeDetails(details);
    }
    if (!metadata.fields().empty()) {
      info.setDynamicMetadata("envoy.filters.udp_listener.dynamic_modules", metadata);
    }
    const Envoy::Formatter::Context context{nullptr, nullptr, nullptr, {}, type};
    for (const auto& log : logs.instances_) {
      log->log(context, info);
    }
  });
}

size_t envoy_dynamic_module_callback_udp_listener_filter_get_datagram_data_chunks_size(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* data = filter->currentData();
  if (!data || !data->buffer_) {
    return 0;
  }

  return data->buffer_->getRawSlices().size();
}

bool envoy_dynamic_module_callback_udp_listener_filter_get_datagram_data_chunks(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr,
    envoy_dynamic_module_type_envoy_buffer* chunks_out) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* data = filter->currentData();
  if (!data || !data->buffer_) {
    return false;
  }

  if (chunks_out == nullptr) {
    return false;
  }

  fillBufferChunks(*data->buffer_, chunks_out);
  return true;
}

size_t envoy_dynamic_module_callback_udp_listener_filter_get_datagram_data_size(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* data = filter->currentData();
  if (!data || !data->buffer_) {
    return 0;
  }
  return data->buffer_->length();
}

bool envoy_dynamic_module_callback_udp_listener_filter_set_datagram_data(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr,
    envoy_dynamic_module_type_module_buffer data) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* current_data = filter->currentData();
  if (!current_data || !current_data->buffer_) {
    return false;
  }

  current_data->buffer_->drain(current_data->buffer_->length());
  if (data.ptr != nullptr && data.length > 0) {
    current_data->buffer_->add(data.ptr, data.length);
  }
  return true;
}

bool envoy_dynamic_module_callback_udp_listener_filter_get_peer_address(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr,
    envoy_dynamic_module_type_envoy_buffer* address_out, uint32_t* port_out) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* current_data = filter->currentData();
  if (!current_data || !current_data->addresses_.peer_) {
    return false;
  }

  const auto& addr = *current_data->addresses_.peer_;
  if (addr.type() != Envoy::Network::Address::Type::Ip) {
    return false;
  }

  const std::string& ip_str = addr.ip()->addressAsString();
  address_out->ptr = const_cast<char*>(ip_str.data());
  address_out->length = ip_str.size();
  *port_out = addr.ip()->port();
  return true;
}

bool envoy_dynamic_module_callback_udp_listener_filter_get_local_address(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr,
    envoy_dynamic_module_type_envoy_buffer* address_out, uint32_t* port_out) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto* current_data = filter->currentData();
  const Envoy::Network::Address::Instance* addr = nullptr;

  if (current_data && current_data->addresses_.local_) {
    addr = current_data->addresses_.local_.get();
  } else if (filter->callbacks()) {
    addr = filter->callbacks()->udpListener().localAddress().get();
  }

  if (!addr || addr->type() != Envoy::Network::Address::Type::Ip) {
    return false;
  }

  const std::string& ip_str = addr->ip()->addressAsString();
  address_out->ptr = const_cast<char*>(ip_str.data());
  address_out->length = ip_str.size();
  *port_out = addr->ip()->port();
  return true;
}

bool envoy_dynamic_module_callback_udp_listener_filter_send_datagram(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr,
    envoy_dynamic_module_type_module_buffer data,
    envoy_dynamic_module_type_module_buffer peer_address, uint32_t peer_port) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);

  Envoy::Buffer::OwnedImpl buffer;
  if (data.ptr && data.length > 0) {
    buffer.add(data.ptr, data.length);
  }

  Envoy::Network::Address::InstanceConstSharedPtr peer_addr;
  if (peer_address.ptr && peer_address.length > 0) {
    std::string ip_str(peer_address.ptr, peer_address.length);
    peer_addr = Envoy::Network::Utility::parseInternetAddressNoThrow(ip_str, peer_port);
    if (!peer_addr) {
      return false;
    }
  } else {
    if (filter->currentData()) {
      peer_addr = filter->currentData()->addresses_.peer_;
    }
  }

  if (!peer_addr) {
    return false;
  }

  const Envoy::Network::Address::Instance* local_addr = nullptr;
  if (filter->currentData()) {
    local_addr = filter->currentData()->addresses_.local_.get();
  }
  if (!local_addr && filter->callbacks()) {
    local_addr = filter->callbacks()->udpListener().localAddress().get();
  }

  if (local_addr && filter->callbacks()) {
    Envoy::Network::UdpSendData udp_data{local_addr->ip(), *peer_addr, buffer};
    filter->callbacks()->udpListener().send(udp_data);
    return true;
  }
  return false;
}

// -----------------------------------------------------------------------------
// Metrics ABI Callbacks
// -----------------------------------------------------------------------------

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_define_counter(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr,
    envoy_dynamic_module_type_module_buffer name, size_t* counter_id_ptr) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  if (config->stat_creation_frozen_) {
    return envoy_dynamic_module_type_metrics_result_Frozen;
  }
  Envoy::Stats::StatName main_stat_name =
      config->metrics().statNamePool().add(absl::string_view(name.ptr, name.length));
  Envoy::Stats::Counter& c =
      Envoy::Stats::Utility::counterFromStatNames(config->metrics().scope(), {main_stat_name});
  *counter_id_ptr = config->metrics().addCounter(MetricRegistry::CounterHandle(c));
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_increment_counter(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr, size_t id,
    uint64_t value) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto counter = filter->getFilterConfig().metrics().getCounterById(id);
  if (!counter.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  counter->add(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_define_gauge(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr,
    envoy_dynamic_module_type_module_buffer name, size_t* gauge_id_ptr) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  if (config->stat_creation_frozen_) {
    return envoy_dynamic_module_type_metrics_result_Frozen;
  }
  Envoy::Stats::StatName main_stat_name =
      config->metrics().statNamePool().add(absl::string_view(name.ptr, name.length));
  Envoy::Stats::Gauge& g = Envoy::Stats::Utility::gaugeFromStatNames(
      config->metrics().scope(), {main_stat_name}, Envoy::Stats::Gauge::ImportMode::Accumulate);
  *gauge_id_ptr = config->metrics().addGauge(MetricRegistry::GaugeHandle(g));
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_set_gauge(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr, size_t id,
    uint64_t value) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto gauge = filter->getFilterConfig().metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->set(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_increment_gauge(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr, size_t id,
    uint64_t value) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto gauge = filter->getFilterConfig().metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->increase(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_decrement_gauge(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr, size_t id,
    uint64_t value) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto gauge = filter->getFilterConfig().metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->decrease(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_define_histogram(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr,
    envoy_dynamic_module_type_module_buffer name, size_t* histogram_id_ptr) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  if (config->stat_creation_frozen_) {
    return envoy_dynamic_module_type_metrics_result_Frozen;
  }
  Envoy::Stats::StatName main_stat_name =
      config->metrics().statNamePool().add(absl::string_view(name.ptr, name.length));
  Envoy::Stats::Histogram& h = Envoy::Stats::Utility::histogramFromStatNames(
      config->metrics().scope(), {main_stat_name}, Envoy::Stats::Histogram::Unit::Unspecified);
  *histogram_id_ptr = config->metrics().addHistogram(MetricRegistry::HistogramHandle(h));
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_record_histogram_value(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr, size_t id,
    uint64_t value) {
  auto* filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  auto histogram = filter->getFilterConfig().metrics().getHistogramById(id);
  if (!histogram.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  histogram->recordValue(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_increment_counter(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr, size_t id,
    uint64_t value) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  auto counter = config->metrics().getCounterById(id);
  if (!counter.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  counter->add(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_increment_gauge(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr, size_t id,
    uint64_t value) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  auto gauge = config->metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->increase(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_decrement_gauge(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr, size_t id,
    uint64_t value) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  auto gauge = config->metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->decrease(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_set_gauge(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr, size_t id,
    uint64_t value) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  auto gauge = config->metrics().getGaugeById(id);
  if (!gauge.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  gauge->set(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

envoy_dynamic_module_type_metrics_result
envoy_dynamic_module_callback_udp_listener_filter_config_record_histogram_value(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr, size_t id,
    uint64_t value) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  auto histogram = config->metrics().getHistogramById(id);
  if (!histogram.has_value()) {
    return envoy_dynamic_module_type_metrics_result_MetricNotFound;
  }
  histogram->recordValue(value);
  return envoy_dynamic_module_type_metrics_result_Success;
}

// -----------------------------------------------------------------------------
// Load Shed Point ABI Callbacks
// -----------------------------------------------------------------------------

envoy_dynamic_module_type_load_shed_point_envoy_ptr
envoy_dynamic_module_callback_udp_listener_filter_config_get_load_shed_point(
    envoy_dynamic_module_type_udp_listener_filter_config_envoy_ptr config_envoy_ptr,
    envoy_dynamic_module_type_module_buffer name) {
  auto* config = static_cast<DynamicModuleUdpListenerFilterConfig*>(config_envoy_ptr);
  if (!config->load_shed_point_provider_.has_value()) {
    return nullptr;
  }
  return config->load_shed_point_provider_->getLoadShedPoint(
      absl::string_view(name.ptr, name.length));
}

// -----------------------------------------------------------------------------
// Misc ABI Callbacks
// -----------------------------------------------------------------------------

uint32_t envoy_dynamic_module_callback_udp_listener_filter_get_worker_index(
    envoy_dynamic_module_type_udp_listener_filter_envoy_ptr filter_envoy_ptr) {
  auto filter = static_cast<DynamicModuleUdpListenerFilter*>(filter_envoy_ptr);
  return filter->workerIndex();
}

} // extern "C"
