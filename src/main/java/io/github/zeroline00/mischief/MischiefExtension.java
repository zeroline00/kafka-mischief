package io.github.zeroline00.mischief;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.AfterTestExecutionCallback;
import org.junit.jupiter.api.extension.BeforeTestExecutionCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;
import org.junit.platform.commons.support.AnnotationSupport;

import org.springframework.test.context.junit.jupiter.SpringExtension;

/** Turns a {@link MischiefTest} method into one test invocation per fault. */
class MischiefExtension implements TestTemplateInvocationContextProvider {

    @Override
    public boolean supportsTestTemplate(ExtensionContext context) {
        return AnnotationSupport.isAnnotated(context.getTestMethod(), MischiefTest.class);
    }

    @Override
    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(ExtensionContext context) {
        MischiefTest test = context.getRequiredTestMethod().getAnnotation(MischiefTest.class);
        return Stream.concat(Stream.of(Fault.NONE), Stream.of(test.faults()))
                .distinct()
                .map(fault -> invocation(test, fault));
    }

    private static TestTemplateInvocationContext invocation(MischiefTest test, Fault fault) {
        return new TestTemplateInvocationContext() {
            @Override
            public String getDisplayName(int index) {
                return fault == Fault.NONE ? "no fault" : fault.name();
            }

            @Override
            public List<Extension> getAdditionalExtensions() {
                return List.of(new Invocation(test, fault));
            }
        };
    }

    /** One run of the test method under one fault. */
    private static final class Invocation
            implements BeforeTestExecutionCallback, AfterTestExecutionCallback, TestExecutionExceptionHandler,
            AfterEachCallback, ParameterResolver {

        private final MischiefTest test;
        private final Fault fault;
        private Run run;

        Invocation(MischiefTest test, Fault fault) {
            this.test = test;
            this.fault = fault;
        }

        @Override
        public boolean supportsParameter(ParameterContext parameter, ExtensionContext context) {
            return parameter.getParameter().getType() == Mischief.class;
        }

        @Override
        public Object resolveParameter(ParameterContext parameter, ExtensionContext context) {
            // resolved before the test starts, so hand out a handle that looks the run up later
            return new Mischief() {
                @Override
                public Fault fault() {
                    return fault;
                }

                @Override
                public void awaitSettled() {
                    run.awaitSettled();
                }
            };
        }

        /** Runs after {@code @BeforeEach}, so the listener starts on freshly reset data. */
        @Override
        public void beforeTestExecution(ExtensionContext context) {
            run = new Run(SpringExtension.getApplicationContext(context), test.listener(), fault,
                    test.stallBeforeListener());
            run.start();
        }

        /** A test that passed although nothing went wrong proves nothing. */
        @Override
        public void afterTestExecution(ExtensionContext context) {
            if (context.getExecutionException().isEmpty() && !run.fired()) {
                throw new AssertionError(fault + " never happened: call mischief.awaitSettled() after sending");
            }
        }

        /** Adds the fault and the record it hit to the failure message. */
        @Override
        public void handleTestExecutionException(ExtensionContext context, Throwable failure) throws Throwable {
            if (fault == Fault.NONE || run == null || !run.fired()) {
                throw failure;
            }
            throw new AssertionError("[" + fault + " on " + run.affected() + "] " + failure.getMessage(), failure);
        }

        @Override
        public void afterEach(ExtensionContext context) {
            if (run != null) {
                run.close();
            }
        }
    }
}
