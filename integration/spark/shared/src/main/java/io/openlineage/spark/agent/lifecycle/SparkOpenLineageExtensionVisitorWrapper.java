/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.spark.agent.lifecycle;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineage.InputDataset;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.DatasetIdentifier.Symlink;
import io.openlineage.spark.agent.util.ExtensionClassloader;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import io.openlineage.spark.extension.OpenLineageExtensionProvider;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;

/**
 * A helper class that uses reflection to call all methods of SparkOpenLineageExtensionVisitor,
 * which are exposed by the extensions implementing interfaces from `spark-extension-interfaces`
 * package.
 */
@Slf4j
public final class SparkOpenLineageExtensionVisitorWrapper {

  private static final String providerCanonicalName =
      "io.openlineage.spark.extension.OpenLineageExtensionProvider";

  /**
   * Guards the provider lookup against a failure which repeats on every attempt instead of moving
   * past the services file or provider which failed. Every known failure moves past it, so the
   * limit is set well above any realistic number of broken providers. The {@link ServiceLoader}
   * iterator does not show whether a failure moved past anything, so all failures count.
   */
  private static final int MAX_PROVIDER_LOOKUP_FAILURES = 100;

  private static ByteBuffer providerClassBytes;
  private static boolean providerFailWarned;

  static {
    try {
      providerClassBytes = getProviderClassBytes(Thread.currentThread().getContextClassLoader());
    } catch (IOException e) {
      providerFailWarned = true;
      log.warn("Failed to load provider class bytes.", e);
    }
  }

  private static final ClassLoader currentThreadClassloader =
      Thread.currentThread().getContextClassLoader();

  /**
   * Stores instances of SparkOpenLineageExtensionVisitor provided by connectors that implement
   * interfaces from spark-extension-interfaces.
   */
  private final List<Object> extensionObjects;

  private final boolean hasLoadedObjects;
  private final ObjectMapper objectMapper =
      OpenLineageClientUtils.newObjectMapper()
          .addMixIn(DatasetIdentifier.class, DatasetIdentifierMixin.class)
          .addMixIn(Symlink.class, SymlinkMixin.class);

  public SparkOpenLineageExtensionVisitorWrapper(SparkOpenLineageConfig config) {
    try {
      extensionObjects = init(config.getTestExtensionProvider());
      this.hasLoadedObjects = !extensionObjects.isEmpty();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public boolean isDefinedAt(Object object) {
    return hasLoadedObjects
        && extensionObjects.stream()
            .map(o -> getMethod(o, "isDefinedAt", Object.class))
            .filter(Optional::isPresent)
            .map(Optional::get)
            .anyMatch(
                objectAndMethod -> {
                  try {
                    return (boolean) objectAndMethod.right.invoke(objectAndMethod.left, object);
                  } catch (Exception e) {
                    log.error(
                        "Can't invoke 'isDefinedAt' method on {} class instance",
                        objectAndMethod.left.getClass().getCanonicalName(),
                        e);
                  }
                  return false;
                });
  }

  public DatasetIdentifier getLineageDatasetIdentifier(
      Object lineageNode, String sparkListenerEventName, Object sqlContext, Object parameters) {
    if (!hasLoadedObjects) {
      return null;
    } else {
      final List<ImmutablePair<Object, Method>> methodsToCall =
          extensionObjects.stream()
              .map(
                  o ->
                      getMethod(o, "apply", Object.class, String.class, Object.class, Object.class))
              .filter(Optional::isPresent)
              .map(Optional::get)
              .collect(Collectors.toList());

      for (ImmutablePair<Object, Method> objectAndMethod : methodsToCall) {
        try {
          Map<String, Object> result =
              (Map<String, Object>)
                  objectAndMethod.right.invoke(
                      objectAndMethod.left,
                      lineageNode,
                      sparkListenerEventName,
                      sqlContext,
                      parameters);
          if (result != null && !result.isEmpty()) {
            return objectMapper.convertValue(result, DatasetIdentifier.class);
          }
        } catch (Exception e) {
          log.warn(
              "Can't invoke apply method on {} class instance",
              objectAndMethod.left.getClass().getCanonicalName(),
              e);
        }
      }
    }
    return null;
  }

  public DatasetIdentifier getLineageDatasetIdentifier(
      Object lineageNode, String sparkListenerEventName) {
    Map<String, Object> datasetIdentifier = callApply(lineageNode, sparkListenerEventName);
    return objectMapper.convertValue(datasetIdentifier, DatasetIdentifier.class);
  }

  @SuppressWarnings("unchecked")
  public Pair<List<InputDataset>, List<Object>> getInputs(
      Object lineageNode, String sparkListenerEventName) {
    Map<String, Object> inputs = callApply(lineageNode, sparkListenerEventName);

    List<Map<String, Object>> datasets = (List<Map<String, Object>>) inputs.get("datasets");
    List<Object> delagateNodes = (List<Object>) inputs.get("delegateNodes");
    return ImmutablePair.of(
        objectMapper.convertValue(datasets, new TypeReference<List<InputDataset>>() {}),
        delagateNodes);
  }

  @SuppressWarnings("unchecked")
  public Pair<List<OpenLineage.OutputDataset>, List<Object>> getOutputs(
      Object lineageNode, String sparkListenerEventName) {
    Map<String, Object> outputs = callApply(lineageNode, sparkListenerEventName);
    List<Map<String, Object>> datasets = (List<Map<String, Object>>) outputs.get("datasets");
    List<Object> delagateNodes = (List<Object>) outputs.get("delegateNodes");
    return ImmutablePair.of(
        objectMapper.convertValue(
            datasets, new TypeReference<List<OpenLineage.OutputDataset>>() {}),
        delagateNodes);
  }

  private Map<String, Object> callApply(Object lineageNode, String sparkListenerEventName) {
    if (!hasLoadedObjects) {
      return Collections.emptyMap();
    } else {
      final List<ImmutablePair<Object, Method>> methodsToCall =
          extensionObjects.stream()
              .map(o -> getMethod(o, "apply", Object.class, String.class))
              .filter(Optional::isPresent)
              .map(Optional::get)
              .collect(Collectors.toList());

      for (ImmutablePair<Object, Method> objectAndMethod : methodsToCall) {
        try {
          Map<String, Object> result =
              (Map<String, Object>)
                  objectAndMethod.right.invoke(
                      objectAndMethod.left, lineageNode, sparkListenerEventName);
          if (result != null && !result.isEmpty()) {
            return result;
          }
        } catch (Exception e) {
          log.error(
              "Can't invoke apply method on {} class instance",
              objectAndMethod.left.getClass().getCanonicalName(),
              e);
        }
      }
    }
    return Collections.emptyMap();
  }

  @SuppressWarnings("PMD") // always point locally
  private Optional<ImmutablePair<Object, Method>> getMethod(
      Object classInstance, String methodName, Class<?>... parameterTypes) {
    try {
      Method method = classInstance.getClass().getMethod(methodName, parameterTypes);
      method.setAccessible(true);
      return Optional.of(ImmutablePair.of(classInstance, method));
    } catch (NoSuchMethodException e) {
      log.warn(
          "No '{}' method found on {} class instance",
          methodName,
          classInstance.getClass().getCanonicalName());
    }
    return Optional.empty();
  }

  private static List<Object> init(String testExtensionProvider) {
    List<Object> objects = new ArrayList<>();
    // The following sequence of operations must be preserved as is.
    // We cannot use ResourceFinder or ServiceLoader to determine if there are any
    // OpenLineageExtensionProvider implementations because doing so involves classloading
    // machinery.
    // As a result, there is no reliable way to bypass the entire mechanism, even if
    // no OpenLineageExtensionProvider implementations are present.

    List<ClassLoader> contextClassloaders =
        Thread.getAllStackTraces().keySet().stream()
            .map(Thread::getContextClassLoader)
            .filter(Objects::nonNull)
            .collect(Collectors.toList());

    for (OpenLineageExtensionProvider service : loadProviders(contextClassloaders)) {
      if (testExtensionProvider == null) {
        loadVisitor(service).ifPresent(objects::add);
      } else if (testExtensionProvider.equals(service.getClass().getCanonicalName())) {
        loadVisitor(service).ifPresent(objects::add);
        break;
      }
    }
    return objects;
  }

  /**
   * Loads extension providers visible to the classloader of this class or to any of the given
   * context classloaders.
   *
   * <p>The classloader of this class is tried first, so a provider it can see always implements its
   * {@link OpenLineageExtensionProvider}. Another classloader may hold its own copy of the
   * interface (for example Hive's isolated metastore client loader). A provider defined there is
   * never a subtype of it, and looking the provider up there would hide a copy of it which another
   * classloader can load, so such classloaders are not used. Providers which fail to load are
   * skipped instead of failing all of them.
   */
  static List<OpenLineageExtensionProvider> loadProviders(
      Collection<ClassLoader> contextClassloaders) {
    // Mutates the state of available classloader(s). OpenLineageExtensionProvider is referenced
    // only after this, so it is resolved after the class may have been defined in a parent
    // classloader.
    loadProviderToAvailableClassloaders(new ArrayList<>(contextClassloaders));

    Set<ClassLoader> orderedClassloaders = new LinkedHashSet<>();
    orderedClassloaders.add(SparkOpenLineageExtensionVisitorWrapper.class.getClassLoader());
    orderedClassloaders.add(OpenLineageExtensionProvider.class.getClassLoader());
    orderedClassloaders.addAll(contextClassloaders);
    List<ClassLoader> availableClassloaders =
        orderedClassloaders.stream()
            .filter(Objects::nonNull)
            .filter(SparkOpenLineageExtensionVisitorWrapper::sharesProviderInterface)
            .collect(Collectors.toList());
    ExtensionClassloader classLoader = new ExtensionClassloader(availableClassloaders);

    Iterator<OpenLineageExtensionProvider> iterator =
        ServiceLoader.load(OpenLineageExtensionProvider.class, classLoader).iterator();
    List<OpenLineageExtensionProvider> providers = new ArrayList<>();
    int failures = 0;
    while (failures < MAX_PROVIDER_LOOKUP_FAILURES) {
      try {
        if (!iterator.hasNext()) {
          return providers;
        }
        providers.add(iterator.next());
      } catch (ServiceConfigurationError | LinkageError e) {
        // the iterator has moved past the services file or provider class which failed, so
        // the next attempt continues with the next one. Java 9+ loads provider classes in
        // hasNext() and Java 8 in next(), so a failure can come from either.
        failures++;
        log.warn("Skipping OpenLineageExtensionProvider which failed to load", e);
      }
    }
    log.warn(
        "Stopped looking up OpenLineageExtensionProvider implementations after {} failures",
        MAX_PROVIDER_LOOKUP_FAILURES);
    return providers;
  }

  /**
   * Returns false for a classloader which resolves {@link OpenLineageExtensionProvider} to a
   * different copy of it, since no provider it defines can be used.
   */
  private static boolean sharesProviderInterface(ClassLoader classloader) {
    try {
      return OpenLineageExtensionProvider.class.equals(
          classloader.loadClass(providerCanonicalName));
    } catch (ClassNotFoundException | LinkageError | RuntimeException e) {
      // it cannot define providers, but it may still list services files of providers which
      // another classloader defines
      return true;
    }
  }

  private static void loadProviderToAvailableClassloaders(List<ClassLoader> classloaders) {
    List<ClassLoader> filteredClassloaders =
        classloaders.stream()
            // Skip the class loader associated with SparkOpenLineageExtensionVisitorWrapper
            .filter(cl -> !(currentThreadClassloader.equals(cl)))
            // Skip class loaders that have already loaded OpenLineageExtensionProvider
            .filter(cl -> !hasLoadedProvider(cl))
            .collect(Collectors.toList());

    if (!filteredClassloaders.isEmpty()) {
      log.warn(
          "An illegal reflective access operation will occur when using the openlineage-spark integration with a "
              + "Spark connector that implements spark-openlineage extension interfaces. \n"
              + "This issue arises when the openlineage-spark integration and the Spark connector are loaded using "
              + "different classloaders. For example, if one library is loaded using the --jars parameter while the other "
              + "is placed in the /usr/lib/spark/jars directory. \n"
              + "In this case, the OpenLineageExtensionProvider class will only be accessible to the class loader that "
              + "loaded the openlineage-spark integration. If the other class loader attempts to access this class, it "
              + "will trigger an illegal reflective access operation.\n"
              + "To prevent this, ensure that both the openlineage-spark integration and the Spark connector are loaded "
              + "using the same class loader. This can be achieved by: \n"
              + "1. Placing both libraries in the /usr/lib/spark/jars directory, or \n"
              + "2. Loading both libraries through the --jars parameter.");
    }

    filteredClassloaders.forEach(
        cl -> {
          try {
            MethodUtils.invokeMethod(
                cl, true, "defineClass", providerCanonicalName, providerClassBytes, null);
            log.trace("{} succeeded to load a class", cl);
          } catch (InvocationTargetException ex) {
            if (!(ex.getCause() instanceof LinkageError)) {
              if (!providerFailWarned) {
                log.error("Failed to load OpenLineageExtensionProvider class", ex.getCause());
              }
              providerFailWarned = true;
            }
          } catch (RuntimeException ex) {
            // On Java 17, if add opens is not used, the defineClass method will throw an
            // InaccessibleObjectException
            // Any workaround is TODO, but we should not crash here
            if (!providerFailWarned) {
              log.warn("{}: Failed to load OpenLineageExtensionProvider class ", cl, ex);
            }
            providerFailWarned = true;
          } catch (Exception e) {
            if (!providerFailWarned) {
              log.warn("{}: Failed to load OpenLineageExtensionProvider class ", cl, e);
            }
            providerFailWarned = true;
          }
        });
  }

  private static boolean hasLoadedProvider(ClassLoader classLoader) {
    try {
      classLoader.loadClass(providerCanonicalName);
      return true;
    } catch (Exception | Error e) {
      log.trace("{} classloader failed to load OpenLineageExtensionProvider class", classLoader, e);
      return false;
    }
  }

  private static ByteBuffer getProviderClassBytes(ClassLoader classLoader) throws IOException {
    String classPath =
        SparkOpenLineageExtensionVisitorWrapper.providerCanonicalName.replace('.', '/') + ".class";

    try (InputStream is = classLoader.getResourceAsStream(classPath)) {
      if (is == null) {
        throw new IOException(
            "Class not found: "
                + SparkOpenLineageExtensionVisitorWrapper.providerCanonicalName
                + " using classloader: "
                + classLoader);
      }

      byte[] bytes = IOUtils.toByteArray(is);
      return ByteBuffer.wrap(bytes);
    }
  }

  /**
   * Instantiates the visitor of the given provider. The visitor is loaded through the provider's
   * classloader, since the connector jar may not be visible to the classloader of this class.
   */
  static Optional<Object> loadVisitor(OpenLineageExtensionProvider provider) {
    try {
      return Optional.of(loadVisitorClass(provider).newInstance());
    } catch (Exception | LinkageError e) {
      log.warn(
          "Skipping OpenLineageExtensionProvider {} whose visitor failed to load",
          provider.getClass().getName(),
          e);
      return Optional.empty();
    }
  }

  private static Class<?> loadVisitorClass(OpenLineageExtensionProvider provider)
      throws ClassNotFoundException {
    String visitorClassName = provider.getVisitorClassName();
    ClassLoader providerClassloader = provider.getClass().getClassLoader();
    try {
      return Class.forName(visitorClassName, true, providerClassloader);
    } catch (ClassNotFoundException | NoClassDefFoundError e) {
      ClassLoader ownClassloader = SparkOpenLineageExtensionVisitorWrapper.class.getClassLoader();
      if (Objects.equals(ownClassloader, providerClassloader)) {
        throw e;
      }
      // the visitor may be visible only to this class, for example when an unshaded connector is
      // in a parent classloader and spark-extension-interfaces is added to the classloader of the
      // agent. The provider's classloader may also find the visitor but fail to link a class which
      // only the classloader of this class can see
      try {
        return Class.forName(visitorClassName, true, ownClassloader);
      } catch (ClassNotFoundException | NoClassDefFoundError fallbackFailure) {
        fallbackFailure.addSuppressed(e);
        throw fallbackFailure;
      }
    }
  }

  @SuppressWarnings("PMD") // always point locally
  private abstract static class DatasetIdentifierMixin {
    private final String name;
    private final String namespace;
    private final List<Symlink> symlinks;

    @JsonCreator
    public DatasetIdentifierMixin(
        @JsonProperty("name") String name,
        @JsonProperty("namespace") String namespace,
        @JsonProperty("symlinks") List<Symlink> symlinks) {
      this.name = name;
      this.namespace = namespace;
      this.symlinks = symlinks;
    }
  }

  @SuppressWarnings("PMD") // always point locally
  private abstract static class SymlinkMixin {
    private final String name;
    private final String namespace;
    private final DatasetIdentifier.SymlinkType type;

    @JsonCreator
    private SymlinkMixin(
        @JsonProperty("name") String name,
        @JsonProperty("namespace") String namespace,
        @JsonProperty("type") DatasetIdentifier.SymlinkType type) {
      this.name = name;
      this.namespace = namespace;
      this.type = type;
    }
  }
}
