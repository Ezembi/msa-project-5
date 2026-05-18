package com.example.batchprocessing;

import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/jobs")
public class JobController {

  private static final Logger log = LoggerFactory.getLogger(JobController.class);

  private final JobLauncher jobLauncher;
  private final Job importProductJob;

  public JobController(JobLauncher jobLauncher, Job importProductJob) {
    this.jobLauncher = jobLauncher;
    this.importProductJob = importProductJob;
  }

  @PostMapping("/import-products")
  public ResponseEntity<Map<String, Object>> runImportProductsJob() throws Exception {
    log.info("Received request to start importProductJob");

    JobParameters params = new JobParametersBuilder()
        .addLong("ts", System.currentTimeMillis())
        .toJobParameters();

    JobExecution execution = jobLauncher.run(importProductJob, params);
    log.info("Finished importProductJob, executionId={}, status={}", execution.getId(), execution.getStatus());

    Map<String, Object> body = new LinkedHashMap<>();
    body.put("jobName", "importProductJob");
    body.put("executionId", execution.getId());
    body.put("status", execution.getStatus().toString());
    body.put("exitCode", execution.getExitStatus().getExitCode());
    return ResponseEntity.ok(body);
  }
}
