package org.jetlinks.community.rule.engine.visual;

import org.hswebframework.web.exception.BusinessException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(basePackageClasses = VisualInstanceController.class)
@Order(Ordered.HIGHEST_PRECEDENCE)
@ConditionalOnProperty(prefix = "rule.engine.visual", name = "enabled", havingValue = "true")
public class VisualErrorHandler {
    public record Problem(int status, String message, String nodeId, String field) {}

    @ExceptionHandler(VisualFlowException.class)
    public ResponseEntity<Problem> invalid(VisualFlowException error) {
        return ResponseEntity.status(422).body(new Problem(422, error.getMessage(), error.getNodeId(), error.getField()));
    }

    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<Problem> business(BusinessException error) {
        int status = error.getStatus() >= 400 && error.getStatus() < 600 ? error.getStatus() : 400;
        return ResponseEntity.status(status).body(new Problem(status, error.getMessage(), null, null));
    }
}
