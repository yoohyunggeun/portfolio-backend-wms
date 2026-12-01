ALTER TABLE resource_event DROP CHECK resource_event_chk_1,ADD CONSTRAINT resource_event_kind_restore CHECK(kind IN('CREATED','UPDATED','TRANSITION','ARCHIVED','RESTORED'));
