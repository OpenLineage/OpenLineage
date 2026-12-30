/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.flink.visitor.facet;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.openlineage.flink.utils.ClassUtils;
import java.net.URL;
import java.net.URLClassLoader;
import org.junit.jupiter.api.Test;

class AvroTypeDatasetFacetVisitorDelegateTest {

  @Test
  void coreAvroAloneDoesNotEnableTheDelegate() throws Exception {
    Class<?> delegate = AvroTypeDatasetFacetVisitorDelegate.class;
    assertTrue(AvroTypeDatasetFacetVisitorDelegate.isApplicable());

    ClassLoader parent =
        new ClassLoader(getClass().getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.apache.flink.formats.avro.")
                || name.equals(delegate.getName())
                || name.equals(ClassUtils.class.getName())) {
              throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
          }
        };
    URL shared = ClassUtils.class.getProtectionDomain().getCodeSource().getLocation();
    URL flink2 = delegate.getProtectionDomain().getCodeSource().getLocation();
    try (URLClassLoader loader = new URLClassLoader(new URL[] {shared, flink2}, parent)) {
      Class<?> utils = loader.loadClass(ClassUtils.class.getName());
      assertTrue((boolean) utils.getMethod("hasAvroClasses").invoke(null));
      Class<?> isolated = loader.loadClass(delegate.getName());
      assertFalse((boolean) isolated.getMethod("isApplicable").invoke(null));
    }
  }
}
