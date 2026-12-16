package foodcards.adapter.service.entityProcessor;

import foodcards.adapter.builder.EntityBuilder;
import foodcards.adapter.dao.AdapterDao;
import foodcards.adapter.dto.KafkaReceiveDTO;
import foodcards.adapter.dto.KafkaSendDTO;
import foodcards.adapter.service.metrics.MetricsService;
import foodcards.adapter.models.AppAdapterConfigEntity;
import foodcards.adapter.models.AppAdapterIoMsgsEntity;
import foodcards.adapter.models.AppAdapterTransEntity;
import foodcards.adapter.service.consumer.UpdateStatusService;
import foodcards.adapter.utils.KafkaSenderUtil;
import foodcards.adapter.service.producer.TaskGenerator.GruTaskGeneratorService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

import static foodcards.adapter.utils.Constants.*;

@RequiredArgsConstructor
@Component("gruProcessor")
@Slf4j
public class GruProcessor implements EntityProcessor {

    private final AdapterDao dao;
    private final GruTaskGeneratorService taskGeneratorService;
    private final EntityBuilder entityBuilder;
    private final KafkaSenderUtil producerService;
    private final UpdateStatusService updateService;

    private final MetricsService metricsService;

    @Override
    public String getSystemId() {
        return "GRU";
    }

    @Override
    @Transactional
    public boolean processOutboundBatch(AppAdapterConfigEntity config) {
        Timer.Sample sample = metricsService.startTimer();

        try {
            KafkaSendDTO sendDTO = taskGeneratorService.generateDTO(config.getEntityType(), config.getEventType());

            if (sendDTO == null) {
                return false;
            }

            String json = producerService.toJson(sendDTO);

            /*
            Формируем сущности для записи
             */
            AppAdapterTransEntity trans = entityBuilder.buildTrans(
                    sendDTO.getRequestId(), config.getEventType());
            trans.setStatus(STATUS_PROGRESS);

            AppAdapterIoMsgsEntity ioMsg = entityBuilder.buildIoMsg(
                    null, config.getEventType(), DIR_OUT, json);

            /*
            Записываем в trans и IoMsgs таблицы информацию
             */
            dao.saveOutboundAudit(trans, ioMsg);

            /*
            Отправляем в kafka
             */
            producerService.send(config.getTopicOut(), sendDTO.getRequestId(), json);
            dao.markTransactionAsSentToKafka(sendDTO.getRequestId());

            metricsService.incSentRecords();
            metricsService.recordAdapterRequest("success");

            log.info("GRU: Успешно отправлен батч, requestId={}", sendDTO.getRequestId());
            return true;

        } catch (Exception e) {

            metricsService.incErrorRecords();
            String result = (e.getMessage() != null && e.getMessage().contains("JSON serialization"))
                    ? "serialization_error" : "error";
            metricsService.recordAdapterRequest(result);
            throw e;

        } finally {
            metricsService.stopTimer(sample);
        }


    }

    @Override
    @Transactional
    public void processInboundBatch(List<String> jsonMessages) {

        int processedCount = 0;

        for (String jsonMessage : jsonMessages) {
            KafkaReceiveDTO receiveDTO;
            try {
                receiveDTO = producerService.getReceiveFromJson(jsonMessage);
            } catch (Exception e) {
                metricsService.recordAdapterResponse("error");
                throw e;
            }
            String requestId = receiveDTO.getRequestId();

            AppAdapterTransEntity trans = dao.findTransByRequestId(requestId);
            if (trans == null) {
                log.warn("Неизвестный requestId: {}. Игнорируем", requestId);
                metricsService.recordAdapterResponse("invalid");
                continue;
            }

            recordResponseDuration(trans);

            AppAdapterIoMsgsEntity ioMsg = entityBuilder.buildIoMsg(trans.getId(), trans.getEventType(), DIR_IN, jsonMessage);
            dao.saveInboundAudit(ioMsg);

            if (STATUS_ERROR.equals(receiveDTO.getStatus()) || receiveDTO.getEvents() == null) {
                updateService.processErrorEvents(receiveDTO.getEvents(), "batch_error");
                metricsService.recordAdapterResponse("business_error");
            } else {
                updateService.processSuccessEvents(receiveDTO.getEvents());
                metricsService.recordAdapterResponse("success");
            }

            dao.markTransactionAsProcessed(requestId);
            ++processedCount;
            log.info("Статус транзакции обновлен на PROCESSED. requestId: {}", requestId);
        }

        metricsService.incProcessedMessages(processedCount);
    }

    private void recordResponseDuration(AppAdapterTransEntity trans) {
        if (trans.getInsTs() == null) {
            return;
        }
        Duration duration = Duration.between(trans.getInsTs(), LocalDateTime.now());
        if (!duration.isNegative()) {
            metricsService.recordAdapterResponseDuration(duration);
        }
    }

}
