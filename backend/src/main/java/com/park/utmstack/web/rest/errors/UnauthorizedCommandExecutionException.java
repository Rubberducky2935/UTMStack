package com.park.utmstack.web.rest.errors;

import org.zalando.problem.AbstractThrowableProblem;
import org.zalando.problem.Status;

public class UnauthorizedCommandExecutionException extends AbstractThrowableProblem {

    private static final long serialVersionUID = 1L;

    public UnauthorizedCommandExecutionException() {
        super(ErrorConstants.DEFAULT_TYPE, "Unauthorized: Only administrators can execute commands on agents", Status.FORBIDDEN);
    }
}
