package com.example.batchprocessing;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * Кладёт URI и HTTP-метод в MDC, чтобы logstash-logback-encoder через <mdc/>
 * прокинул их в JSON-логи (поля app.uri и app.httpMethod в Kibana).
 * traceId / spanId уже кладёт в MDC Brave (через MdcScopeDecorator) - вручную не трогаем.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestTracingFilter implements Filter {

  public static final String MDC_URI = "uri";
  public static final String MDC_METHOD = "httpMethod";

  @Override
  public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
      throws IOException, ServletException {
    if (request instanceof HttpServletRequest httpReq) {
      MDC.put(MDC_URI, httpReq.getRequestURI());
      MDC.put(MDC_METHOD, httpReq.getMethod());
    }
    try {
      chain.doFilter(request, response);
    } finally {
      MDC.remove(MDC_URI);
      MDC.remove(MDC_METHOD);
    }
  }
}
