/*
 * Copyright 2017-2026 O2 Czech Republic, a.s.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package cz.o2.proxima.direct.io.elasticsearch;

import cz.o2.proxima.core.repository.AttributeDescriptor;
import cz.o2.proxima.core.storage.StreamElement;
import cz.o2.proxima.internal.com.google.gson.JsonObject;
import java.io.Serializable;
import java.util.Optional;

/** Formats {@link StreamElement}s into Elasticsearch JSON documents and document IDs. */
public interface DocumentFormatter extends Serializable {

  /** Default {@link DocumentFormatter} wrapping metadata and JSON-serialized attribute value. */
  class Default implements DocumentFormatter {

    private static final long serialVersionUID = 1L;

    @Override
    public String toJson(StreamElement element) {
      final JsonObject jsonObject = new JsonObject();

      jsonObject.addProperty("key", element.getKey());
      jsonObject.addProperty("entity", element.getEntityDescriptor().getName());
      jsonObject.addProperty("attribute", element.getAttribute());
      jsonObject.addProperty("timestamp", element.getStamp());
      jsonObject.addProperty("uuid", element.getUuid());
      jsonObject.addProperty("updated_at", System.currentTimeMillis());

      final Optional<Object> data = element.getParsed();
      if (data.isPresent()) {
        @SuppressWarnings("unchecked")
        final AttributeDescriptor<Object> attributeDescriptor =
            (AttributeDescriptor<Object>) element.getAttributeDescriptor();
        final String dataJson = attributeDescriptor.getValueSerializer().asJsonValue(data.get());
        jsonObject.addProperty("data", "${data}");
        return jsonObject.toString().replace("\"${data}\"", dataJson);
      }

      return jsonObject.toString();
    }
  }

  /**
   * Convert given {@link StreamElement} to a JSON document string.
   *
   * @param element the stream element to serialize
   * @return JSON document payload
   */
  String toJson(StreamElement element);

  /**
   * Compute Elasticsearch document {@code _id} for given {@link StreamElement}.
   *
   * <p>Returning {@code null} or an empty string omits {@code _id} from {@code index}/{@code
   * create} bulk requests so Elasticsearch auto-generates an ID (useful for data streams).
   *
   * @param element the stream element
   * @return Elasticsearch document ID
   */
  default String toKey(StreamElement element) {
    return element.getKey() + ":" + element.getAttribute();
  }
}
