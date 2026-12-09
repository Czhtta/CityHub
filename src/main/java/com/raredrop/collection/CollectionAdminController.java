package com.raredrop.collection;

import com.raredrop.common.Result;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/admin/collection")
@RequiredArgsConstructor
public class CollectionAdminController {
    private final CollectionAdminService service;

    @PostMapping
    public Result create(@RequestBody CollectionForm form) {
        return Result.ok(service.create(form));
    }

    @PostMapping("/{id}/preheat")
    public Result preheat(@PathVariable("id") long id) {
        service.preheat(id);
        return Result.ok();
    }

    @PostMapping("/{id}/off")
    public Result off(@PathVariable("id") long id) {
        service.takeOff(id);
        return Result.ok();
    }
}
