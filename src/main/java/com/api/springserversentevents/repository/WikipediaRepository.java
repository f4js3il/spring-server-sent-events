package com.api.springserversentevents.repository;

import com.api.springserversentevents.payload.WikipediaEdit;
import io.spring.streamsource.Sink;
import io.spring.streamsource.Source;
import io.spring.streamsource.task.SourceTask;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.Objects;

@Component
public class WikipediaRepository {

    private static final String WIKIPEDIA_STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange";

    private final RestClient restClient;
    private final JsonMapper jsonMapper;


    public WikipediaRepository(RestClient.Builder restClient, JsonMapper jsonMapper) {
        this.restClient = restClient.baseUrl(WIKIPEDIA_STREAM_URL)
                .defaultHeader("User-Agent", "shalu/test/0.1")
                .build();
        this.jsonMapper = jsonMapper;
    }

    public Source<WikipediaEdit> wikipediaEdits() {
        return SourceTask.fromProducer((Sink<WikipediaEdit> sink) -> {
             InputStream inputStream = restClient.get()
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .body(InputStream.class);

            Objects.requireNonNull(inputStream, "Wikipedia sent an empty response");

            try (BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(inputStream))) {
                String line;
                while((line = bufferedReader.readLine()) != null) {
                        WikipediaEdit wikipediaEdit = WikipediaEdit.from(jsonMapper.readTree(line));
                        sink.send(wikipediaEdit);
                }
            } catch (IOException e) {
                throw new RuntimeException("Error reading from Wikipedia stream", e);
            }
        }).start();
    }
}
