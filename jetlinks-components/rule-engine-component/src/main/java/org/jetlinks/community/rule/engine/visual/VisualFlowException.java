package org.jetlinks.community.rule.engine.visual;

import lombok.Getter;

@Getter
public class VisualFlowException extends IllegalArgumentException {
    private final String nodeId;
    private final String field;

    public VisualFlowException(String nodeId, String field, String message) {
        super(message);
        this.nodeId = nodeId;
        this.field = field;
    }
}
