package com.example.template.controller;

import com.example.template.dto.ErrorDetail;
import com.example.template.persistence.streamstore.StoreFullException;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import jakarta.inject.Singleton;

/**
 * 507: the stream store is full and refuses every new message until it is rebuilt. The message
 * holds only counts.
 */
@Produces
@Singleton
public class StoreFullExceptionHandler
        implements ExceptionHandler<StoreFullException, HttpResponse<ErrorDetail>> {

    @Override
    public HttpResponse<ErrorDetail> handle(HttpRequest request, StoreFullException e) {
        return HttpResponse.<ErrorDetail>status(HttpStatus.INSUFFICIENT_STORAGE)
                .body(new ErrorDetail(e.getMessage()));
    }
}
