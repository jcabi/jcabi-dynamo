/*
 * SPDX-FileCopyrightText: Copyright (c) 2012-2026 Yegor Bugayenko
 * SPDX-License-Identifier: MIT
 */
package com.jcabi.dynamo.mock;

import com.jcabi.dynamo.Attributes;
import com.jcabi.dynamo.Credentials;
import com.jcabi.dynamo.Dosage;
import com.jcabi.dynamo.Item;
import com.jcabi.dynamo.Region;
import com.jcabi.dynamo.Table;
import com.jcabi.dynamo.Valve;
import java.util.Collection;
import java.util.Iterator;
import java.util.Map;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.model.Condition;

/**
 * Test case for {@link MkFrame}.
 *
 * @since 0.10
 */
final class MkFrameTest {

    @Test
    void filtersWithWhereClause() throws Exception {
        final String name = "whére";
        final String key = "kéy";
        final String attr = "ättr";
        final Region region = new MkRegion(
            new H2Data().with(name, new String[]{key}, attr)
        );
        final Table table = region.table(name);
        table.put(
            new Attributes().with(key, "1").with(attr, "föo")
        );
        table.put(
            new Attributes().with(key, "2").with(attr, "bär")
        );
        MatcherAssert.assertThat(
            "does not filter items by where clause",
            table.frame().where(key, "1").size(),
            Matchers.equalTo(1)
        );
    }

    @Test
    void returnsTableReference() throws Exception {
        final String name = "täble";
        MatcherAssert.assertThat(
            "does not return table from frame",
            new MkRegion(
                new H2Data().with(name, new String[]{"clé"})
            ).table(name).frame().table(),
            Matchers.notNullValue()
        );
    }

    @Test
    void countsSizeOfItems() throws Exception {
        final String name = "síze";
        final String key = "kéy";
        final Region region = new MkRegion(
            new H2Data().with(name, new String[]{key})
        );
        final Table table = region.table(name);
        table.put(new Attributes().with(key, "73921"));
        table.put(new Attributes().with(key, "48302"));
        MatcherAssert.assertThat(
            "does not count items correctly",
            table.frame().size(),
            Matchers.equalTo(2)
        );
    }

    @Test
    void ignoresValveInThrough() throws Exception {
        final String name = "dürch";
        final String key = "kéy";
        final Region region = new MkRegion(
            new H2Data().with(name, new String[]{key})
        );
        final Table table = region.table(name);
        table.put(new Attributes().with(key, "91234"));
        MatcherAssert.assertThat(
            "does not return same frame from through",
            table.frame().through(
                new Valve() {
                    @Override
                    public Dosage fetch(
                        final Credentials credentials,
                        final String tbl,
                        final Map<String, Condition> conditions,
                        final Collection<String> keys) {
                        return new Dosage.Empty();
                    }

                    @Override
                    public int count(
                        final Credentials credentials,
                        final String tbl,
                        final Map<String, Condition> conditions) {
                        return 0;
                    }
                }
            ).size(),
            Matchers.equalTo(1)
        );
    }

    @Test
    void iteratesOverEmptyFrame() throws Exception {
        final String name = "émpty";
        MatcherAssert.assertThat(
            "does not iterate over empty frame",
            new MkRegion(
                new H2Data().with(name, new String[]{"schlüssel"})
            ).table(name).frame().iterator().hasNext(),
            Matchers.is(false)
        );
    }

    @Test
    void removesTheRowFromTheTable() throws Exception {
        final String name = "deletion";
        final String key = "item";
        final Table table = new MkRegion(
            new H2Data().with(name, new String[]{key})
        ).table(name);
        table.put(new Attributes().with(key, "one"));
        final Iterator<Item> iter = table.frame().iterator();
        iter.next();
        iter.remove();
        Assertions.assertEquals(0, table.frame().size(), "Removal must delete the stored row");
    }

    @Test
    void deletesOnlyTheReturnedCompositeKey() throws Exception {
        final String name = "selected";
        final String part = "category";
        final String sort = "sequence";
        final String label = "state";
        final Table table = new MkRegion(
            new H2Data().with(name, new String[]{part, sort}, label)
        ).table(name);
        table.put(new Attributes().with(part, "shared").with(sort, 1).with(label, "open"));
        table.put(new Attributes().with(part, "shared").with(sort, 2).with(label, "closed"));
        table.put(new Attributes().with(part, "other").with(sort, 1).with(label, "open"));
        final Iterator<Item> iter = table.frame().where(label, "open").iterator();
        final Item removed = iter.next();
        final String category = removed.get(part).s();
        final String seq = removed.get(sort).s();
        Assertions.assertAll(
            () -> Assertions.assertTrue(
                iter.hasNext(), "The filtered frame must have another item"
            ),
            () -> {
                iter.remove();
                Assertions.assertAll(
                    () -> Assertions.assertEquals(
                        0, table.frame().where(part, category).where(sort, seq).size(),
                        "Only the selected composite key should be deleted"
                    ),
                    () -> Assertions.assertEquals(
                        2, table.frame().size(), "The other two rows must remain"
                    ),
                    () -> Assertions.assertEquals(
                        1, table.frame().where(label, "open").size(), "One matching row must remain"
                    )
                );
            },
            () -> {
                iter.next();
                iter.remove();
                Assertions.assertEquals(
                    1, table.frame().size(), "The second removal must delete its row"
                );
            }
        );
    }

    @Test
    void requiresNextBeforeEachRemoval() throws Exception {
        final String name = "iter_state";
        final String key = "entry";
        final Table table = new MkRegion(
            new H2Data().with(name, new String[]{key})
        ).table(name);
        table.put(new Attributes().with(key, "present"));
        final Iterator<Item> iter = table.frame().iterator();
        Assertions.assertAll(
            () -> Assertions.assertThrows(IllegalStateException.class, iter::remove),
            () -> {
                iter.next();
                iter.remove();
                Assertions.assertThrows(IllegalStateException.class, iter::remove);
            }
        );
    }
}
