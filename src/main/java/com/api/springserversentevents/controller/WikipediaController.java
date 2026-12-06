package com.api.springserversentevents.controller;

import com.api.springserversentevents.payload.WikipediaEdit;
import com.api.springserversentevents.repository.WikipediaRepository;
import io.spring.streamsource.Source;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.http.MediaType;
import tools.jackson.databind.json.JsonMapper;

import java.awt.*;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

@RestController
public class WikipediaController {

    private final WikipediaRepository wikipediaRepository;
    private final JsonMapper jsonMapper;

    public WikipediaController(WikipediaRepository wikipediaRepository, JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
        this.wikipediaRepository = wikipediaRepository;
    }

    @GetMapping(path="/wikipedia/edits", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public void streamWikipediaEdits(HttpServletResponse response) throws IOException, InterruptedException {
        response.setContentType(MediaType.TEXT_EVENT_STREAM_VALUE);
        OutputStream out = response.getOutputStream();

        try (Source<WikipediaEdit> wikipediaEdits = wikipediaRepository.wikipediaEdits()) {   // closing the Source hangs up on Wikipedia
            while (wikipediaEdits.receiveNext()) {          // blocks until Wikipedia sends the next change
                WikipediaEdit wikipediaEdit = wikipediaEdits.next();
                if (wikipediaEdit.wiki().equals("enwiki")) {
                    send(out, wikipediaEdit);               // throws when the browser has gone away
                }
            }
        }
    }

    private void send(OutputStream out, WikipediaEdit wikipediaEdit) throws IOException {
        out.write(("data: " + jsonMapper.writeValueAsString(wikipediaEdit) + "\n\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }
}
